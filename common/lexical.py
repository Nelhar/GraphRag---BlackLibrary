"""Токены запроса для лексической ветки поиска (аудит A8).

Dense-поиск по bge-m3 плохо различает точные термины: «SLA Inversion»,
«ISO 15288», «Handcrafted SQL» находятся только по смыслу, а чанк с
определением проигрывает похожим по теме. Лексика дополняет, не заменяет.

Без морфологии: для кириллицы ≥6 букв отрезаем 2 последние — грубый
стемминг, который ловит «отказов/отказы/отказа» одним префиксом.
"""
import re

_WORD = re.compile(r"[0-9a-zа-яё]+")
_CYR = re.compile(r"[а-яё]")

STOP = frozenset("""
the and for with from that this what how are was were into over under about between
its not but can use using where which when why who does
как что это для при или над под без про где когда почему зачем который которая которые
его она они оно них чем так там тут все всё есть быть был была были
найди найти написано говорится объясняется описан описано описывается
""".split())


def tokenize(query: str) -> list[str]:
    out: list[str] = []
    for w in _WORD.findall(query.lower()):
        if len(w) < 3 or w in STOP:
            continue
        if _CYR.search(w) and len(w) >= 6:
            w = w[:-2]
        if w not in out:
            out.append(w)
    return out
