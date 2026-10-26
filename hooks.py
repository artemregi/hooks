"""Хуки и призывы к сценарию + база хуков из залётов. Правила – knowledge/hooks.md.
    python hooks.py build            – выписать первые фразы залётов из банка в базу хуков (только новые ролики)
    python hooks.py top [тип]        – лучшие хуки базы: у кого больше множитель к обычным просмотрам
    python hooks.py list             – последние 10 сценариев с номерами
    python hooks.py last             – 10 хуков и 3 призыва к последнему сценарию → Telegram
    python hooks.py for <сценарий>   – то же к любому сценарию: номер из list, имя файла из scripts или ссылка на оригинал

Кодовое слово для призывов – строка HOOKS_KEYWORD в .env.
Готовые хуки сохраняются в папку hooks: <имя сценария>.md."""
import config  # первым: переключает на окружение .venv
import json
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from lib import db, llm, tg
from lib.common import log, now

RULES = config.KNOWLEDGE / "hooks.md"
OUT = config.ROOT / "hooks"
KEYWORD = os.getenv("HOOKS_KEYWORD", "").strip().strip("«»\"'").strip()
TYPES = ["результат", "вопрос", "против мнения", "ошибка", "история", "список", "демонстрация", "обращение",
         "известное имя", "эксперимент", "страх / потеря", "секрет"]
HOOKS_COUNT = 10
CTAS_COUNT = 3
MAX_WORDS = 15            # хук – 3–5 секунд речи
BATCH = 25                # расшифровок за один запрос к Claude при сборе базы
BANK_PER_TYPE = 3         # примеров каждого типа в запросе
BANK_MIN_RELEVANCE = 5    # оценка темы в write.py: 5–7 – соседняя тема, 8–10 – прямо твоя

SCHEMA = """CREATE TABLE IF NOT EXISTS hooks (
    reel_id TEXT PRIMARY KEY, blogger TEXT, views INTEGER, multiplier REAL,
    hook TEXT, hook_ru TEXT, type TEXT, formula TEXT, elements TEXT, added TEXT)"""

EXTRACT = """Ниже расшифровки залетевших коротких роликов. Для каждого выпиши хук – то, что сказано в первые 3–5 секунд
(обычно 1–2 первых предложения, не больше 25 слов). Если в начале нет речи (песня, бессвязные слова) – usable=false.

Верни JSON-массив, по объекту на ролик:
{{"id": "как во входе", "usable": true, "hook": "дословно, язык оригинала", "hook_ru": "по-русски, живо, как сказал бы блогер",
  "type": "один из: {types}", "formula": "шаблон хука с [пропусками], по-русски",
  "elements": ["из: свежесть, про меня, известное имя, близость, конфликт, необычность, продолжение"]}}

{items}"""

GEN = """Ты пишешь хуки и призывы к рилсу автора. Метод – одна начинка, много хуков, разные призывы. Правила:
<rules>
{rules}
</rules>

Кто автор и его зритель:
<profile>
{profile}
</profile>

Как автор говорит (пиши его словами):
<style>
{style}
</style>

Сценарий. Первая фраза – старый хук, в конце – призыв, всё между ними – начинка:
<script>
{script}
</script>

Хуки из залетевших роликов ниши, лучшие по множителю к обычным просмотрам автора (множитель · тип · хук · формула):
<bank>
{bank}
</bank>

Задача:
1. Выпиши начинку: текст сценария без первой фразы-хука и без призыва в конце. Весь ролик – хук, начинка и призыв –
   должен уложиться в 30–60 секунд, это 70–150 слов, если в профиле не сказано другое. Длиннее – сократи: убери повторы,
   второе доказательство и вступление, которое повторяет хук. Формулировки сценария сохраняй, новых фактов не добавляй.
2. Напиши {hooks_count} хуков к этой начинке. Каждый – другого типа из списка: {types}.
   Каждый обещает ровно то, что начинка выполняет, не больше. Про зрителя, а не про автора. До {max_words} слов.
   В каждом минимум 2 элемента заголовка из 7. Хук стыкуется с первой фразой начинки без склейки по смыслу.
   Опирайся на формулы из <bank>: в based_on напиши формулу, от которой шёл (или «правила», если база пустая).
3. Напиши {ctas_count} призыва с кодовым словом {keyword}: «напиши слово {keyword} моему боту, ссылка в шапке профиля». Каждый – одно действие.
   Отличаются формулировкой и тем, как сказано, что человек получит за слово. Что он получит – только как в профиле,
   раздел «Куда ведём». Если там не сказано, не обещай ничего конкретного.
Цифры, имена, кейсы и истории – только из сценария и профиля. Ничего не выдумывай.
Язык простой разговорный: человек, который не ведёт блог, понимает каждую фразу с одного раза. Без жаргона и терминов;
у каждого числа и шага понятно, к чему он. Длинное тире не используй, только «–».
{feedback}
Ответь только JSON-объектом:
{{"body": "начинка целиком", "body_start": "первая фраза начинки",
 "hooks": [{{"type": "...", "text": "...", "based_on": "..."}}],
 "ctas": [{{"text": "..."}}]}}"""

CHECK = """Ты строгий редактор рилсов. Проверь хуки и призывы. Ищешь, почему зритель пролистает. Похвала не нужна.

<rules>
{rules}
</rules>
<profile>
{profile}
</profile>

Начинка ролика:
<body>
{body}
</body>

Хуки и призывы (JSON):
<set>
{items}
</set>

Хук не проходит (ok=false), если:
- он про автора, а не про зрителя: «я собрал», «моя система», «мой метод» в первой фразе;
- человек не из ниши не поймёт его с одного раза: термин, жаргон, число или шаг, про которые непонятно, к чему они;
- обещает больше, чем выполняет начинка, или не стыкуется с первой фразой начинки;
- в нём цифра, имя, кейс или история, которых нет в начинке и профиле;
- «сегодня расскажу», «всем привет» или заезженное: «почему никто не говорит», «меня возненавидят, но», «нейросети заменят всех»;
- он повторяет другой хук по смыслу или не похож на свой тип;
- в нём больше {max_words} слов.
Призыв не проходит, если в нём больше одного действия, нет кодового слова {keyword} или обещано то, чего нет в профиле.

Ответь только JSON-объектом, n – номер по порядку с 1:
{{"hooks": [{{"n": 1, "ok": true, "why": "если ok=false: что не так → как исправить"}}],
 "ctas": [{{"n": 1, "ok": true, "why": ""}}]}}"""


def kb(name):
    p = config.KNOWLEDGE / name
    return p.read_text(encoding="utf-8") if p.exists() else ""


def connect():
    con = db.connect()
    con.execute(SCHEMA)
    return con


def dash(x):
    """Длинное тире не пишем нигде – меняем на «–» во всех строках ответа."""
    if isinstance(x, str):
        return x.replace("\u2014", "–").strip()
    if isinstance(x, list):
        return [dash(v) for v in x]
    if isinstance(x, dict):
        return {k: dash(v) for k, v in x.items()}
    return x


# ---------- база хуков из залётов ----------

def build():
    """Первые фразы залётов из банка → таблица hooks. Уже разобранные ролики второй раз не разбираются."""
    con = connect()
    rows = [dict(r) for r in con.execute(
        "SELECT r.id, r.blogger, r.views, r.multiplier, r.transcript FROM reels r "
        "LEFT JOIN hooks h ON h.reel_id = r.id WHERE h.reel_id IS NULL AND r.transcript IS NOT NULL "
        "AND length(r.transcript) > 40 AND r.multiplier >= ? AND COALESCE(r.error, '') != 'реклама'",
        (config.OUTLIER_X,))]
    if not rows:
        log(f"База хуков: новых залётов нет, в базе {count(con)}")
        return 0
    log(f"База хуков: разбираю залёты, их {len(rows)}")
    batches = [rows[i:i + BATCH] for i in range(0, len(rows), BATCH)]

    def one(b):
        items = "\n\n".join(f'<reel id="{r["id"]}">{r["transcript"][:600]}</reel>' for r in b)
        try:
            return b, llm.ask_json(EXTRACT.format(types=", ".join(TYPES), items=items), model=config.SCORE_MODEL,
                                   timeout=600)
        except llm.LLMError as e:
            log(f"База хуков: пачка не разобрана – {str(e)[:200]}")
            return b, None

    added = 0
    with ThreadPoolExecutor(config.PARALLEL) as pool:
        for b, out in pool.map(one, batches):
            meta = {r["id"]: r for r in b}
            for h in out if isinstance(out, list) else []:
                r = meta.get(h.get("id")) if isinstance(h, dict) else None
                if not r:
                    continue
                h = dash(h) if h.get("usable") else {}   # без речи в начале – запоминаем пустым, чтобы не разбирать снова
                con.execute("INSERT OR REPLACE INTO hooks VALUES (?,?,?,?,?,?,?,?,?,?)",
                            (r["id"], r["blogger"], r["views"], r["multiplier"], h.get("hook"), h.get("hook_ru"),
                             h.get("type"), h.get("formula"), json.dumps(h.get("elements") or [], ensure_ascii=False),
                             now()))
                added += bool(h)
            con.commit()
    log(f"База хуков: +{added}, всего {count(con)}")
    return added


def count(con):
    return con.execute("SELECT COUNT(*) FROM hooks WHERE hook_ru IS NOT NULL").fetchone()[0]


def top(kind=None, limit=20):
    """Лучшие хуки по множителю. Только ролики своей и соседней темы (и добавленные по ссылке без оценки)."""
    con = connect()
    q = ("SELECT h.* FROM hooks h LEFT JOIN reels r ON r.id = h.reel_id WHERE h.hook_ru IS NOT NULL "
         "AND (r.relevance IS NULL OR r.relevance >= ?)" + (" AND h.type = ?" if kind else "") +
         " ORDER BY h.multiplier DESC, h.views DESC LIMIT ?")
    args = (BANK_MIN_RELEVANCE, kind, limit) if kind else (BANK_MIN_RELEVANCE, limit)
    return [dict(r) for r in con.execute(q, args)]


def bank_text():
    lines = [f"×{h['multiplier']} · {t} · {h['hook_ru']} · {h['formula']}" for t in TYPES for h in top(t, BANK_PER_TYPE)]
    return "\n".join(lines) or "(база пока пустая – опирайся на правила)"


# ---------- сценарии ----------

def scripts():
    """Сценарии из scripts, новые первыми: по дате в имени файла, внутри дня – по времени записи."""
    return sorted(config.SCRIPTS.glob("*.md"), key=lambda p: (p.name[:10], p.stat().st_mtime), reverse=True)


def find(arg):
    files = scripts()
    arg = arg.strip()
    if arg.isdigit() and len(arg) <= 3:
        if 1 <= int(arg) <= len(files):
            return files[int(arg) - 1]
        raise ValueError(f"Сценария номер {arg} нет: всего {len(files)}. Посмотри номера: python hooks.py list")
    p = Path(arg)
    for c in (p, config.SCRIPTS / p.name, config.SCRIPTS / f"{p.name}.md"):
        if c.suffix == ".md" and c.is_file():
            return c
    m = re.search(r"/(?:reel|reels|p)/([A-Za-z0-9_-]+)", arg)
    rid = m[1] if m else arg
    for f in files:
        if f.stem[11:] == rid or f.stem == rid:
            return f
    raise ValueError(f"Сценарий «{arg}» не найден. Посмотри номера: python hooks.py list")


def read_script(path):
    """→ (название, текст для Claude). Сценарий из write.py – из JSON в конце файла; написанный руками – как есть."""
    text = path.read_text(encoding="utf-8")
    m = re.search(r"<!--\s*(\{.*\})\s*-->\s*$", text, re.S)
    if m:
        try:
            res = json.loads(m[1])
            b = res.get("body", res)
            say = "\n".join(r.get("say", "") for r in b.get("rows", []) if isinstance(r, dict))
            if say.strip():
                return b.get("thought") or path.stem, say.strip()
        except (ValueError, AttributeError):
            pass
    visible = (text[:m.start()] if m else text).strip()
    first = next((ln for ln in visible.splitlines() if ln.strip()), path.stem)
    return first.lstrip("🎬#* ").strip(), visible


def problems(g, chk):
    """Отметки проверки + то, что видно и без Claude: длина хука, кодовое слово в призыве."""
    bad = []
    for kind, items in (("hooks", g["hooks"]), ("ctas", g["ctas"])):
        marks = {x.get("n"): x for x in chk.get(kind, []) if isinstance(x, dict)} if isinstance(chk, dict) else {}
        for i, it in enumerate(items, 1):
            why = [] if marks.get(i, {}).get("ok", True) else [marks[i].get("why") or "не прошёл проверку"]
            if kind == "hooks" and len(re.findall(r"\w+", it.get("text", ""))) > MAX_WORDS:
                why.append(f"длиннее {MAX_WORDS} слов – сократи")
            if kind == "ctas" and KEYWORD.lower() not in it.get("text", "").lower():
                why.append(f"нет кодового слова {KEYWORD}")
            it["ok"], it["why"] = not why, "; ".join(why)
            if why:
                bad.append(f"{'Хук' if kind == 'hooks' else 'Призыв'} {i} «{it.get('text', '')}»: {it['why']}")
    return bad


def generate(script, ctx, bank):
    feedback, g = "", None
    for n in range(1, config.ATTEMPTS + 1):
        g = dash(llm.ask_json(GEN.format(
            rules=ctx["rules"], profile=ctx["profile"], style=ctx["style"], script=script, bank=bank,
            hooks_count=HOOKS_COUNT, ctas_count=CTAS_COUNT, types=", ".join(TYPES), max_words=MAX_WORDS,
            keyword=KEYWORD, feedback=feedback), model=config.WRITE_MODEL))
        if not isinstance(g, dict) or not g.get("hooks") or not g.get("ctas"):
            raise llm.LLMError("Claude вернул хуки без нужных полей")
        g["hooks"] = [h for h in g["hooks"] if isinstance(h, dict) and h.get("text")][:HOOKS_COUNT]
        g["ctas"] = [c for c in g["ctas"] if isinstance(c, dict) and c.get("text")][:CTAS_COUNT]
        items = {"hooks": [{"type": h.get("type"), "text": h["text"]} for h in g["hooks"]],
                 "ctas": [c["text"] for c in g["ctas"]]}
        chk = llm.ask_json(CHECK.format(rules=ctx["rules"], profile=ctx["profile"], body=g.get("body", ""),
                                        items=json.dumps(items, ensure_ascii=False, indent=1), max_words=MAX_WORDS,
                                        keyword=KEYWORD), model=config.WRITE_MODEL)
        bad = problems(g, chk)
        g["attempt"] = n
        log(f"Хуки, попытка {n}: не прошли проверку {len(bad)}")
        if not bad:
            break
        feedback = ("\nПредыдущая версия:\n" + json.dumps({k: g[k] for k in ("body", "hooks", "ctas")}, ensure_ascii=False)
                    + "\nЭто НЕ прошло проверку – перепиши только это, остальное оставь слово в слово:\n- "
                    + "\n- ".join(bad) + "\n")
    return g


def messages(title, path, g):
    msgs = [f"🪝 «{title}»\n{len(g['hooks'])} хуков и {len(g['ctas'])} призыва к сценарию {path.name}.\n\n"
            "Прочитай хуки вслух и выбери тот, который легче сказать. Нажми на него → «Ответить» → запиши голосовое: "
            "хук, потом начинку, потом один призыв.",
            "Начинка\n\n" + g.get("body", "")]
    for i, h in enumerate(g["hooks"], 1):
        msgs.append(f"Хук {i}/{len(g['hooks'])} · {h.get('type', '')}\n\n{h['text']}"
                    + ("" if h.get("ok", True) else f"\n\n⚠️ Проверка: {h['why']}"))
    for i, c in enumerate(g["ctas"], 1):
        msgs.append(f"Призыв {i}/{len(g['ctas'])}\n\n{c['text']}"
                    + ("" if c.get("ok", True) else f"\n\n⚠️ Проверка: {c['why']}"))
    return msgs


def make(path, send=True):
    if not KEYWORD:
        sys.exit("Нет кодового слова: впиши в .env строку HOOKS_KEYWORD=СЛОВО (как в knowledge/passport.md, «Куда ведём»)")
    ctx = {"rules": kb("hooks.md"), "profile": kb("passport.md"), "style": kb("style.md")}
    if not ctx["rules"]:
        sys.exit("Нет knowledge/hooks.md – скопируй его из модуля хуков")
    if not ctx["profile"]:
        sys.exit("Нет knowledge/passport.md – сначала сделай паспорт: python passport.py")
    title, script = read_script(path)
    try:
        build()   # новые залёты за ночь – в базу, обычно это несколько роликов
    except Exception as e:
        log(f"База хуков не обновилась – {str(e)[:200]}. Пишу по той, что есть")
    log(f"Пишу хуки к {path.name}")
    g = generate(script, ctx, bank_text())
    msgs = messages(title, path, g)
    OUT.mkdir(exist_ok=True)
    out = OUT / f"{path.stem}.md"
    out.write_text("\n\n---\n\n".join(msgs) + "\n\n<!--\n" + json.dumps(g, ensure_ascii=False, indent=1) + "\n-->\n",
                   encoding="utf-8")
    sent = 0
    if send:
        for m in msgs:
            if not tg.send(m):
                break
            sent += 1
    bad = sum(not x.get("ok", True) for x in g["hooks"] + g["ctas"])
    log(f"Хуки готовы: {out.relative_to(config.ROOT)}, с замечаниями {bad}"
        + (f", в Telegram отправлено сообщений: {sent} из {len(msgs)}" if send else ""))
    if send and sent < len(msgs):
        print("\n\n".join(msgs))
    return out


def show_list(n=10):
    files = scripts()[:n]
    if not files:
        print("В папке scripts пока нет сценариев.")
    for i, f in enumerate(files, 1):
        mark = "✅ хуки есть" if (OUT / f"{f.stem}.md").exists() else ""
        print(f"{i:>2}. {f.name}  {read_script(f)[0][:70]}  {mark}")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        if cmd == "build":
            build()
        elif cmd == "top":
            rows = top(" ".join(sys.argv[2:]) or None)
            if not rows:
                print("В базе пока нет хуков. Запусти: python hooks.py build")
            for h in rows:
                print(f"×{h['multiplier']:<6} {h['type']:<16} {h['hook_ru']}")
        elif cmd == "list":
            show_list()
        elif cmd == "last":
            files = scripts()
            if not files:
                sys.exit("В папке scripts пока нет сценариев.")
            make(files[0])
        elif cmd == "for" and len(sys.argv) > 2:
            make(find(" ".join(sys.argv[2:])))
        else:
            print(__doc__)
    except (ValueError, llm.LLMError) as e:
        log(f"Хуки не сделаны: {e}")
        sys.exit(1)
