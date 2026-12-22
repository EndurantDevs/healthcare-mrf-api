# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Pure-data canonical provider language registry and compiled synonym lookups."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_WHITESPACE_RE = re.compile(r"\s+")
_ENGLISH_STOPWORD_CODES = frozenset(
    {
        "am",
        "an",
        "as",
        "at",
        "be",
        "by",
        "do",
        "go",
        "he",
        "hi",
        "in",
        "is",
        "it",
        "my",
        "no",
        "of",
        "on",
        "or",
        "so",
        "to",
        "up",
        "us",
        "we",
    }
)


@dataclass(frozen=True, slots=True)
class LanguageSpec:
    """Declarative specification for one canonical BCP-47 provider language."""

    code: str
    display: str
    code_aliases: tuple[str, ...] = ()
    text_code_aliases: tuple[str, ...] = ()
    label_synonyms: tuple[str, ...] = ()
    parent_code: str | None = None


def language_label_key(raw_text: str) -> str:
    """Fold case, strip accents and punctuation, and collapse whitespace."""
    collapsed = _WHITESPACE_RE.sub(" ", raw_text).strip()
    if not collapsed:
        return ""
    decomposed = unicodedata.normalize("NFKD", collapsed.casefold())
    without_marks = "".join(character for character in decomposed if not unicodedata.combining(character))
    return _NON_ALNUM_RE.sub(" ", without_marks).strip()


LANGUAGE_SPECS: tuple[LanguageSpec, ...] = (
    # Major world and US clinical languages
    LanguageSpec(
        code="en",
        display="English",
        code_aliases=("eng", "engl"),
        text_code_aliases=("eng", "engl"),
        label_synonyms=("american english", "british english"),
    ),
    LanguageSpec(
        code="es",
        display="Spanish",
        code_aliases=("spa", "span"),
        text_code_aliases=("spa", "span"),
        label_synonyms=(
            "castilian",
            "castilian spanish",
            "spanish castilian",
            "mexican spanish",
            "latin american spanish",
            "spainish",
            "spanich",
            "spannish",
            "spansih",
            "spanis",
            "spansh",
        ),
    ),
    # Chinese family
    LanguageSpec(
        code="zh",
        display="Chinese",
        code_aliases=("chi", "zho", "chin"),
        text_code_aliases=("chi", "zho", "chin"),
        label_synonyms=("chinese other", "chinese - other"),
    ),
    LanguageSpec(
        code="cmn",
        display="Mandarin Chinese",
        code_aliases=("cmn", "mandar", "mand"),
        text_code_aliases=("cmn", "mandar", "mand"),
        label_synonyms=(
            "mandarin",
            "taiwanese mandarin",
            "chinese mandarin",
            "chinese - mandarin",
            "chinese (mandarin)",
            "mandarin (china-traditional)",
            "mandarin (china-simplified)",
            "mandarin china traditional",
            "mandarin china simplified",
            "putonghua",
        ),
        parent_code="zh",
    ),
    LanguageSpec(
        code="yue",
        display="Cantonese",
        code_aliases=("yue", "cant"),
        text_code_aliases=("yue", "cant"),
        label_synonyms=(
            "yue chinese",
            "chinese cantonese",
            "chinese - cantonese",
            "chinese (cantonese)",
            "cantonese chinese",
        ),
        parent_code="zh",
    ),
    LanguageSpec(
        code="nan",
        display="Taiwanese",
        code_aliases=("nan", "taiw"),
        text_code_aliases=("nan", "taiw"),
        label_synonyms=(
            "taiwanese hokkien",
            "min nan",
            "min nan chinese",
            "hokkien",
            "fukien",
            "fujianese",
            "teochew",
        ),
        parent_code="zh",
    ),
    LanguageSpec(
        code="wuu",
        display="Shanghainese",
        code_aliases=("wuu",),
        text_code_aliases=("wuu",),
        label_synonyms=("wu chinese", "shanghai"),
        parent_code="zh",
    ),
    LanguageSpec(
        code="hak",
        display="Hakka",
        code_aliases=("hak",),
        text_code_aliases=("hak",),
        label_synonyms=("hakka chinese",),
        parent_code="zh",
    ),
    LanguageSpec(
        code="zh-Hans",
        display="Simplified Chinese",
        label_synonyms=("chinese simplified", "zh-hans"),
        parent_code="zh",
    ),
    LanguageSpec(
        code="zh-Hant",
        display="Traditional Chinese",
        label_synonyms=("chinese traditional", "zh-hant"),
        parent_code="zh",
    ),
    # Sign language family
    LanguageSpec(
        code="sgn",
        display="Sign Language",
        code_aliases=("sgn",),
        text_code_aliases=("sgn",),
        label_synonyms=("sign languages", "sign-language", "sign"),
    ),
    LanguageSpec(
        code="ase",
        display="American Sign Language",
        code_aliases=("ase",),
        text_code_aliases=("ase",),
        label_synonyms=("asl", "sign language asl", "sign language american", "american sign"),
        parent_code="sgn",
    ),
    LanguageSpec(
        code="ils",
        display="International Sign",
        code_aliases=("ils",),
        text_code_aliases=("ils",),
        parent_code="sgn",
    ),
    # Tagalog / Philippine languages
    LanguageSpec(
        code="tl",
        display="Tagalog",
        code_aliases=("tgl", "fil"),
        text_code_aliases=("tgl", "fil"),
        label_synonyms=(
            "filipino",
            "pilipino",
            "tagalog filipino",
            "filipino tagalog",
            "tagalog (filipino)",
            "filipino (tagalog)",
            "tagalog/filipino",
            "filipino/tagalog",
            "filipino-tagalog",
            "tagalog-filipino",
            "tagalogfilipino",
            "tagalo",
        ),
    ),
    LanguageSpec(
        code="ceb",
        display="Cebuano",
        code_aliases=("ceb",),
        text_code_aliases=("ceb",),
        label_synonyms=("visayan", "bisaya"),
    ),
    LanguageSpec(
        code="ilo",
        display="Ilocano",
        code_aliases=("ilo",),
        text_code_aliases=("ilo",),
        label_synonyms=("iloko", "ilokano"),
    ),
    # Persian / Arabic / Middle Eastern
    LanguageSpec(
        code="fa",
        display="Persian",
        code_aliases=("fas", "per", "pes", "prs", "fars", "pers"),
        text_code_aliases=("fas", "per", "pes", "prs", "fars", "pers"),
        label_synonyms=(
            "farsi",
            "dari",
            "afghan persian",
            "iranian persian",
            "iranian",
            "persian farsi",
            "farsi persian",
            "farsi (persian)",
            "persian (farsi)",
            "persian modern",
            "persian, modern",
            "farsi (iran)",
        ),
    ),
    LanguageSpec(
        code="ar",
        display="Arabic",
        code_aliases=(
            "ara",
            "arab",
            "arb",
            "arz",
            "apc",
            "acm",
            "acq",
            "aeb",
            "afb",
            "ajp",
            "apd",
            "arq",
            "ars",
            "ary",
        ),
        text_code_aliases=(
            "ara",
            "arab",
            "arb",
            "arz",
            "apc",
            "acm",
            "acq",
            "aeb",
            "afb",
            "ajp",
            "apd",
            "arq",
            "ars",
            "ary",
        ),
        label_synonyms=(
            "egyptian arabic",
            "north levantine arabic",
            "levantine arabic",
            "lebanese",
            "egyptian",
            "modern standard arabic",
        ),
    ),
    LanguageSpec(code="he", display="Hebrew", code_aliases=("heb", "iw", "hebr"), text_code_aliases=("heb", "hebr")),
    LanguageSpec(
        code="arc",
        display="Aramaic",
        code_aliases=("arc",),
        text_code_aliases=("arc",),
        label_synonyms=("neo aramaic", "neo-aramaic"),
    ),
    LanguageSpec(
        code="aii",
        display="Assyrian Neo-Aramaic",
        code_aliases=("aii",),
        text_code_aliases=("aii",),
        label_synonyms=("assyrian",),
    ),
    LanguageSpec(
        code="cld",
        display="Chaldean Neo-Aramaic",
        code_aliases=("cld",),
        text_code_aliases=("cld",),
        label_synonyms=("chaldean",),
    ),
    # European languages
    LanguageSpec(
        code="fr",
        display="French",
        code_aliases=("fra", "fre", "fren"),
        text_code_aliases=("fra", "fre", "fren"),
        label_synonyms=("canadian french", "swiss french", "belgian french"),
    ),
    LanguageSpec(
        code="de",
        display="German",
        code_aliases=("deu", "ger", "germ"),
        text_code_aliases=("deu", "ger", "germ"),
        label_synonyms=("swiss german", "austrian german"),
    ),
    LanguageSpec(code="it", display="Italian", code_aliases=("ita", "ital"), text_code_aliases=("ita", "ital")),
    LanguageSpec(
        code="pt",
        display="Portuguese",
        code_aliases=("por", "port"),
        text_code_aliases=("por", "port"),
        label_synonyms=("brazilian portuguese", "european portuguese", "portugese"),
    ),
    LanguageSpec(
        code="ru",
        display="Russian",
        code_aliases=("rus", "russ"),
        text_code_aliases=("rus", "russ"),
        label_synonyms=("russain",),
    ),
    LanguageSpec(code="pl", display="Polish", code_aliases=("pol",), text_code_aliases=("pol",)),
    LanguageSpec(
        code="uk", display="Ukrainian", code_aliases=("ukr",), text_code_aliases=("ukr",), label_synonyms=("ukranian",)
    ),
    LanguageSpec(
        code="be", display="Belarusian", code_aliases=("bel",), label_synonyms=("belorussian", "byelorussian")
    ),
    LanguageSpec(
        code="el",
        display="Greek",
        code_aliases=("ell", "gre", "grk"),
        text_code_aliases=("ell", "gre", "grk"),
        label_synonyms=("modern greek", "modern greek 1453", "modern greek (1453-)", "greek modern", "greek, modern"),
    ),
    LanguageSpec(
        code="nl",
        display="Dutch",
        code_aliases=("dut", "nld"),
        text_code_aliases=("dut", "nld"),
        label_synonyms=("flemish", "flemish dutch", "dutch flemish"),
    ),
    LanguageSpec(
        code="ro",
        display="Romanian",
        code_aliases=("ron", "rum", "mo"),
        text_code_aliases=("ron", "rum"),
        label_synonyms=("rumanian", "roumanian", "romania", "moldavian", "moldovan"),
    ),
    LanguageSpec(
        code="rom", display="Romany", code_aliases=("rom",), text_code_aliases=("rom",), label_synonyms=("romani",)
    ),
    LanguageSpec(
        code="sh",
        display="Serbo-Croatian",
        code_aliases=("hbs",),
        text_code_aliases=("hbs",),
        label_synonyms=("serbo croatian", "serbo croation", "serbo-croation"),
    ),
    LanguageSpec(code="sr", display="Serbian", code_aliases=("srp",), text_code_aliases=("srp",), parent_code="sh"),
    LanguageSpec(code="hr", display="Croatian", code_aliases=("hrv",), text_code_aliases=("hrv",), parent_code="sh"),
    LanguageSpec(code="bs", display="Bosnian", code_aliases=("bos",), text_code_aliases=("bos",), parent_code="sh"),
    LanguageSpec(code="sq", display="Albanian", code_aliases=("alb", "sqi"), text_code_aliases=("alb", "sqi")),
    LanguageSpec(code="bg", display="Bulgarian", code_aliases=("bul",), text_code_aliases=("bul",)),
    LanguageSpec(code="cs", display="Czech", code_aliases=("ces", "cze"), text_code_aliases=("ces", "cze")),
    LanguageSpec(
        code="sk",
        display="Slovak",
        code_aliases=("slk", "slo"),
        text_code_aliases=("slk",),
        label_synonyms=("slovakian",),
    ),
    LanguageSpec(
        code="sl", display="Slovenian", code_aliases=("slv",), text_code_aliases=("slv",), label_synonyms=("slovene",)
    ),
    LanguageSpec(code="hu", display="Hungarian", code_aliases=("hun",), text_code_aliases=("hun",)),
    LanguageSpec(code="mk", display="Macedonian", code_aliases=("mac", "mkd")),
    LanguageSpec(code="da", display="Danish", code_aliases=("dan",)),
    LanguageSpec(
        code="no",
        display="Norwegian",
        code_aliases=("nb", "nn", "nob", "nno", "nor"),
        text_code_aliases=("nob", "nno", "nor"),
        label_synonyms=("norwegian bokmal", "norwegian nynorsk", "bokmal", "nynorsk"),
    ),
    LanguageSpec(code="sv", display="Swedish", code_aliases=("swe",), text_code_aliases=("swe",)),
    LanguageSpec(code="fi", display="Finnish", code_aliases=("fin",)),
    LanguageSpec(code="is", display="Icelandic", code_aliases=("ice", "isl")),
    LanguageSpec(code="et", display="Estonian", code_aliases=("est",), text_code_aliases=("est",)),
    LanguageSpec(code="lv", display="Latvian", code_aliases=("lav",), text_code_aliases=("lav",)),
    LanguageSpec(code="lt", display="Lithuanian", code_aliases=("lit",)),
    LanguageSpec(code="ca", display="Catalan", code_aliases=("cat",), label_synonyms=("valencian",)),
    LanguageSpec(code="eu", display="Basque", code_aliases=("eus", "baq")),
    LanguageSpec(code="gl", display="Galician", code_aliases=("glg",)),
    LanguageSpec(code="cy", display="Welsh", code_aliases=("cym", "wel")),
    LanguageSpec(code="ga", display="Irish", code_aliases=("gle",), label_synonyms=("irish gaelic",)),
    LanguageSpec(code="gd", display="Scottish Gaelic", code_aliases=("gla",), label_synonyms=("gaelic",)),
    LanguageSpec(code="br", display="Breton", code_aliases=("bre",)),
    LanguageSpec(code="fy", display="Western Frisian", code_aliases=("fry",), label_synonyms=("frisian",)),
    LanguageSpec(code="lb", display="Luxembourgish", code_aliases=("ltz",)),
    LanguageSpec(code="fo", display="Faroese", code_aliases=("fao",)),
    LanguageSpec(code="mt", display="Maltese", code_aliases=("mlt",), text_code_aliases=("mlt",)),
    LanguageSpec(code="yi", display="Yiddish", code_aliases=("yid", "ji"), text_code_aliases=("yid",)),
    LanguageSpec(code="la", display="Latin", code_aliases=("lat",)),
    LanguageSpec(code="eo", display="Esperanto", code_aliases=("epo",)),
    LanguageSpec(code="io", display="Ido", code_aliases=("ido",), text_code_aliases=("ido",)),
    # South Asian languages
    LanguageSpec(
        code="hi",
        display="Hindi",
        code_aliases=("hin", "hndi"),
        text_code_aliases=("hin", "hndi"),
        label_synonyms=("hindhi", "hindu"),
    ),
    LanguageSpec(code="hif", display="Fiji Hindi", code_aliases=("hif",)),
    LanguageSpec(
        code="ur", display="Urdu", code_aliases=("urd",), text_code_aliases=("urd",), label_synonyms=("ordu", "urdi")
    ),
    LanguageSpec(
        code="bn",
        display="Bengali",
        code_aliases=("ben",),
        text_code_aliases=("ben",),
        label_synonyms=("bangla", "bengali bangla", "bengali (bangla)"),
    ),
    LanguageSpec(
        code="pa",
        display="Punjabi",
        code_aliases=("pan", "punj"),
        text_code_aliases=("pan", "punj"),
        label_synonyms=("panjabi",),
    ),
    LanguageSpec(
        code="gu",
        display="Gujarati",
        code_aliases=("guj", "guja"),
        text_code_aliases=("guj", "guja"),
        label_synonyms=("gujrati", "gujurati", "gujarathi", "guajarati", "gujarti", "gujrathi"),
    ),
    LanguageSpec(code="ta", display="Tamil", code_aliases=("tam",), text_code_aliases=("tam",)),
    LanguageSpec(
        code="te",
        display="Telugu",
        code_aliases=("tel",),
        text_code_aliases=("tel",),
        label_synonyms=("telegu", "telgu", "telagu"),
    ),
    LanguageSpec(code="kn", display="Kannada", code_aliases=("kan",), text_code_aliases=("kan",)),
    LanguageSpec(code="ml", display="Malayalam", code_aliases=("mal",), text_code_aliases=("mal",)),
    LanguageSpec(code="mr", display="Marathi", code_aliases=("mar",), text_code_aliases=("mar",)),
    LanguageSpec(
        code="ne",
        display="Nepali",
        code_aliases=("nep", "npi"),
        label_synonyms=("nepalese", "nepali individual language"),
    ),
    LanguageSpec(code="si", display="Sinhala", code_aliases=("sin",), label_synonyms=("sinhalese",)),
    LanguageSpec(code="ps", display="Pashto", code_aliases=("pus",), label_synonyms=("pushto", "pashtu")),
    LanguageSpec(code="sd", display="Sindhi", code_aliases=("snd",), label_synonyms=("sindi",)),
    LanguageSpec(code="as", display="Assamese", code_aliases=("asm",)),
    LanguageSpec(code="or", display="Odia", code_aliases=("ori",), label_synonyms=("oriya",)),
    LanguageSpec(code="ks", display="Kashmiri", code_aliases=("kas",), text_code_aliases=("kas",)),
    LanguageSpec(code="kok", display="Konkani", code_aliases=("kok",), text_code_aliases=("kok",)),
    LanguageSpec(code="sa", display="Sanskrit", code_aliases=("san",)),
    LanguageSpec(
        code="skr", display="Saraiki", code_aliases=("skr",), text_code_aliases=("skr",), label_synonyms=("seraiki",)
    ),
    LanguageSpec(code="dz", display="Dzongkha", code_aliases=("dzo",), label_synonyms=("bhutanese",)),
    # East & Southeast Asian languages
    LanguageSpec(code="vi", display="Vietnamese", code_aliases=("vie", "viet"), text_code_aliases=("vie", "viet")),
    LanguageSpec(code="ko", display="Korean", code_aliases=("kor", "kore"), text_code_aliases=("kor", "kore")),
    LanguageSpec(
        code="ja", display="Japanese", code_aliases=("jpn",), text_code_aliases=("jpn",), label_synonyms=("japanesee",)
    ),
    LanguageSpec(code="th", display="Thai", code_aliases=("tha",), text_code_aliases=("tha",)),
    LanguageSpec(
        code="km",
        display="Khmer",
        code_aliases=("khm",),
        text_code_aliases=("khm",),
        label_synonyms=("cambodian", "central khmer"),
    ),
    LanguageSpec(code="lo", display="Lao", code_aliases=("lao",), label_synonyms=("laotian",)),
    LanguageSpec(code="my", display="Burmese", code_aliases=("bur", "mya"), label_synonyms=("myanmar",)),
    LanguageSpec(code="hmn", display="Hmong", code_aliases=("hmn",), text_code_aliases=("hmn",)),
    LanguageSpec(
        code="ms",
        display="Malay",
        code_aliases=("msa", "may", "zsm"),
        label_synonyms=("bahasa malaysia", "bahasa melayu", "malaysian"),
    ),
    LanguageSpec(code="id", display="Indonesian", code_aliases=("ind", "in"), label_synonyms=("bahasa indonesia",)),
    LanguageSpec(code="ace", display="Achinese", code_aliases=("ace",), label_synonyms=("acehnese",)),
    LanguageSpec(code="bo", display="Tibetan", code_aliases=("bod", "tib")),
    LanguageSpec(code="mn", display="Mongolian", code_aliases=("mon",)),
    # Caucasus, Turkic, & Central Asian languages
    LanguageSpec(code="tr", display="Turkish", code_aliases=("tur",), text_code_aliases=("tur",)),
    LanguageSpec(code="hy", display="Armenian", code_aliases=("arm", "hye"), text_code_aliases=("hye",)),
    LanguageSpec(code="ka", display="Georgian", code_aliases=("geo", "kat"), text_code_aliases=("geo", "kat")),
    LanguageSpec(code="az", display="Azerbaijani", code_aliases=("aze",), label_synonyms=("azeri",)),
    LanguageSpec(code="ku", display="Kurdish", code_aliases=("kur",)),
    LanguageSpec(code="kk", display="Kazakh", code_aliases=("kaz",)),
    LanguageSpec(code="uz", display="Uzbek", code_aliases=("uzb",)),
    LanguageSpec(code="ky", display="Kyrgyz", code_aliases=("kir",), label_synonyms=("kirghiz",)),
    LanguageSpec(code="tg", display="Tajik", code_aliases=("tgk",)),
    LanguageSpec(code="tk", display="Turkmen", code_aliases=("tuk",)),
    LanguageSpec(code="tt", display="Tatar", code_aliases=("tat",)),
    LanguageSpec(code="ce", display="Chechen", code_aliases=("che",)),
    LanguageSpec(code="ab", display="Abkhazian", code_aliases=("abk",), label_synonyms=("abkhaz",)),
    # Creole & Caribbean languages
    LanguageSpec(
        code="ht",
        display="Haitian Creole",
        code_aliases=("hat",),
        text_code_aliases=("hat",),
        label_synonyms=("haitian", "haitian-creole", "kreyol", "creole haitian"),
    ),
    LanguageSpec(
        code="kea",
        display="Cape Verdean Creole",
        code_aliases=("kea",),
        text_code_aliases=("kea",),
        label_synonyms=("cape verdean", "cape verde creole", "kabuverdianu", "cabo verdean creole"),
    ),
    # African languages
    LanguageSpec(
        code="sw",
        display="Swahili",
        code_aliases=("swa", "swh"),
        text_code_aliases=("swa", "swh"),
        label_synonyms=("kiswahili", "swahili macrolanguage", "swahili (macrolanguage)"),
    ),
    LanguageSpec(code="am", display="Amharic", code_aliases=("amh",), text_code_aliases=("amh",)),
    LanguageSpec(code="ti", display="Tigrinya", code_aliases=("tir",)),
    LanguageSpec(code="tig", display="Tigre", code_aliases=("tig",), text_code_aliases=("tig",)),
    LanguageSpec(code="om", display="Oromo", code_aliases=("orm",)),
    LanguageSpec(code="aa", display="Afar", code_aliases=("aar",)),
    LanguageSpec(code="so", display="Somali", code_aliases=("som",), text_code_aliases=("som",)),
    LanguageSpec(code="af", display="Afrikaans", code_aliases=("afr", "afrika"), text_code_aliases=("afr", "afrika")),
    LanguageSpec(code="ha", display="Hausa", code_aliases=("hau",)),
    LanguageSpec(code="ig", display="Igbo", code_aliases=("ibo",), text_code_aliases=("ibo",)),
    LanguageSpec(code="yo", display="Yoruba", code_aliases=("yor",)),
    LanguageSpec(code="tw", display="Twi", code_aliases=("twi",)),
    LanguageSpec(code="ak", display="Akan", code_aliases=("aka",)),
    LanguageSpec(code="ee", display="Ewe", code_aliases=("ewe",)),
    LanguageSpec(code="wo", display="Wolof", code_aliases=("wol",)),
    LanguageSpec(code="ff", display="Fulah", code_aliases=("ful",), label_synonyms=("fulani", "pulaar")),
    LanguageSpec(code="bm", display="Bambara", code_aliases=("bam",)),
    LanguageSpec(code="ln", display="Lingala", code_aliases=("lin",)),
    LanguageSpec(code="sg", display="Sango", code_aliases=("sag",)),
    LanguageSpec(code="vai", display="Vai", code_aliases=("vai",), text_code_aliases=("vai",)),
    LanguageSpec(code="rw", display="Kinyarwanda", code_aliases=("kin",)),
    LanguageSpec(code="rn", display="Kirundi", code_aliases=("run",), label_synonyms=("rundi",)),
    LanguageSpec(code="lg", display="Ganda", code_aliases=("lug",), label_synonyms=("luganda",)),
    LanguageSpec(code="ny", display="Chichewa", code_aliases=("nya",), label_synonyms=("nyanja",)),
    LanguageSpec(code="sn", display="Shona", code_aliases=("sna",)),
    LanguageSpec(code="zu", display="Zulu", code_aliases=("zul",)),
    LanguageSpec(code="xh", display="Xhosa", code_aliases=("xho",)),
    LanguageSpec(code="st", display="Southern Sotho", code_aliases=("sot",), label_synonyms=("sesotho", "sotho")),
    LanguageSpec(code="tn", display="Tswana", code_aliases=("tsn",), label_synonyms=("setswana",)),
    LanguageSpec(code="mg", display="Malagasy", code_aliases=("mlg",)),
    LanguageSpec(code="bin", display="Edo", code_aliases=("bin",)),
    # Americas & Pacific languages
    LanguageSpec(code="nv", display="Navajo", code_aliases=("nav",)),
    LanguageSpec(code="cr", display="Cree", code_aliases=("cre",)),
    LanguageSpec(code="ik", display="Inupiaq", code_aliases=("ipk",)),
    LanguageSpec(code="kl", display="Greenlandic", code_aliases=("kal",), label_synonyms=("kalaallisut",)),
    LanguageSpec(code="gn", display="Guarani", code_aliases=("grn",)),
    LanguageSpec(code="qu", display="Quechua", code_aliases=("que",)),
    LanguageSpec(code="haw", display="Hawaiian", code_aliases=("haw",), text_code_aliases=("haw",)),
    LanguageSpec(code="ch", display="Chamorro", code_aliases=("cha",)),
    LanguageSpec(code="to", display="Tongan", code_aliases=("ton",), label_synonyms=("tonga",)),
    LanguageSpec(code="sm", display="Samoan", code_aliases=("smo",)),
    LanguageSpec(code="fj", display="Fijian", code_aliases=("fij",)),
    LanguageSpec(code="ty", display="Tahitian", code_aliases=("tah",)),
    LanguageSpec(code="bi", display="Bislama", code_aliases=("bis",)),
)

TEXT_SUBSUMPTION_PARENTS_BY_KEY: dict[str, frozenset[str]] = {
    "creole": frozenset({"ht", "kea"}),
    "french creole": frozenset({"ht"}),
    "portuguese creole": frozenset({"kea"}),
    "philippine": frozenset({"tl", "ceb", "ilo"}),
}

SPACE_SPLITTABLE_LANGUAGE_KEYS: frozenset[str] = frozenset(
    {
        "albanian",
        "amharic",
        "arabic",
        "armenian",
        "bengali",
        "bosnian",
        "bulgarian",
        "burmese",
        "cantonese",
        "croatian",
        "czech",
        "danish",
        "dutch",
        "english",
        "farsi",
        "filipino",
        "finnish",
        "french",
        "german",
        "greek",
        "gujarati",
        "hebrew",
        "hindi",
        "hungarian",
        "indonesian",
        "italian",
        "japanese",
        "kannada",
        "khmer",
        "korean",
        "malay",
        "malayalam",
        "mandarin",
        "marathi",
        "nepali",
        "norwegian",
        "pashto",
        "persian",
        "polish",
        "portuguese",
        "punjabi",
        "romanian",
        "russian",
        "serbian",
        "slovak",
        "slovenian",
        "somali",
        "spanish",
        "swahili",
        "swedish",
        "tagalog",
        "tamil",
        "telugu",
        "thai",
        "turkish",
        "ukrainian",
        "urdu",
        "vietnamese",
        "yiddish",
    }
)

NON_LANGUAGE_LABEL_KEYS: frozenset[str] = frozenset(
    {
        "",
        "1453",
        "access to multiple languages",
        "all",
        "all available languages",
        "all languages",
        "all languages available",
        "all languages offered",
        "all languages through service",
        "ancient",
        "and",
        "any",
        "asian",
        "basic",
        "bilingual",
        "conversational",
        "creoles",
        "creoles and pidgins",
        "crp",
        "decline to state",
        "declined",
        "english based creoles and pidgins",
        "f",
        "fluent",
        "hispanic",
        "lang",
        "language",
        "languages",
        "limited",
        "m",
        "many",
        "many languages",
        "mis",
        "modern",
        "most",
        "most languages",
        "mul",
        "multilingual",
        "multiple",
        "multiple languages",
        "n",
        "n a",
        "na",
        "nil",
        "no",
        "non english",
        "none",
        "not applicable",
        "not available",
        "not provided",
        "not reported",
        "not specified",
        "null",
        "only",
        "or",
        "ot",
        "oth",
        "other",
        "other language",
        "other languages",
        "others",
        "pidgins",
        "refused",
        "retired",
        "some",
        "to",
        "und",
        "undetermined",
        "unk",
        "unknown",
        "unspecified",
        "various",
        "y",
        "yes",
        "zxx",
    }
)

UNKNOWN_CODE_KEYS: frozenset[str] = frozenset(
    {
        "n a",
        "na",
        "none",
        "nil",
        "null",
        "not applicable",
        "not available",
        "not provided",
        "not reported",
        "not specified",
        "und",
        "undetermined",
        "unk",
        "unknown",
        "unspecified",
        "zxx",
        "mis",
        "mul",
        "ot",
        "oth",
    }
)

NON_LANGUAGE_PATTERN_RE = re.compile(
    r"(?:"
    r"\b(?:interp|interpreter|interpreters|interpretation|interpreting|translation|translator|translators|"
    r"language\s+line|languageline|cyracom|martti|propio|voyce|telelanguage|vendor|vendors|"
    r"att\s+services|relay\s+service|relay\s+services|tty|tdd|"
    r"video\s+or\s+phone|remote\s+service|online\s+translat|hospital\s+provided\s+service)\b"
    r"|at\s*&\s*t"
    r"|\b(?:employees?\s+speaks?|staff\s+speaks?|staff\s+only|office\s+staff|"
    r"through\s+(?:a\s+)?(?:language\s+)?services?)\b"
    r")",
    re.IGNORECASE,
)


def _register_alias(
    code_by_alias: dict[str, str],
    alias: str,
    target_code: str,
) -> None:
    normalized_alias = alias.strip().casefold()
    existing = code_by_alias.get(normalized_alias)
    if existing is not None and existing != target_code:
        raise ValueError(f"Duplicate language code alias {normalized_alias!r}: {existing!r} vs {target_code!r}")
    code_by_alias[normalized_alias] = target_code


def _register_label(
    language_by_label_key: dict[str, tuple[str, str]],
    raw_label: str,
    target_pair: tuple[str, str],
) -> None:
    key = language_label_key(raw_label)
    if not key:
        raise ValueError(f"Empty language label key for {target_pair[0]!r}")
    if key in _ENGLISH_STOPWORD_CODES:
        raise ValueError(f"Stopword {key!r} must not be registered in free-text language lookup")
    if key in NON_LANGUAGE_LABEL_KEYS:
        raise ValueError(f"Non-language key {key!r} collides with language {target_pair[0]!r}")
    existing = language_by_label_key.get(key)
    if existing is not None and existing[0] != target_pair[0]:
        raise ValueError(f"Duplicate language label key {key!r}: {existing[0]!r} vs {target_pair[0]!r}")
    language_by_label_key[key] = target_pair


def _compile_language_registry(
    specs: tuple[LanguageSpec, ...],
) -> tuple[dict[str, str], dict[str, tuple[str, str]], dict[str, str], dict[str, str]]:
    display_by_code: dict[str, str] = {}
    language_by_label_key: dict[str, tuple[str, str]] = {}
    code_by_alias: dict[str, str] = {}
    parent_by_child_code: dict[str, str] = {}
    for spec in specs:
        if spec.code in display_by_code:
            raise ValueError(f"Duplicate canonical language code: {spec.code!r}")
        display_by_code[spec.code] = spec.display
        if spec.parent_code is not None:
            parent_by_child_code[spec.code] = spec.parent_code
        target_pair = (spec.code, spec.display)
        _register_label(language_by_label_key, spec.display, target_pair)
        for alias in (*spec.code_aliases, *spec.text_code_aliases):
            _register_alias(code_by_alias, alias, spec.code)
        for text_alias in spec.text_code_aliases:
            if len(text_alias.strip()) < 3:
                raise ValueError(f"text_code_alias {text_alias!r} must be at least 3 characters")
            _register_label(language_by_label_key, text_alias, target_pair)
        for synonym in spec.label_synonyms:
            _register_label(language_by_label_key, synonym, target_pair)
    if not set(parent_by_child_code.values()) <= set(display_by_code):
        missing = sorted(set(parent_by_child_code.values()) - set(display_by_code))
        raise ValueError(f"Parent language code(s) missing from registry: {missing}")
    if code_by_alias.get("rom") != "rom":
        raise ValueError("Guardrail violated: 'rom' must remain Romany, never Romanian")
    return display_by_code, language_by_label_key, code_by_alias, parent_by_child_code


(
    DISPLAY_BY_CODE,
    LANGUAGE_BY_LABEL_KEY,
    CODE_BY_ALIAS,
    PARENT_BY_CHILD_CODE,
) = _compile_language_registry(LANGUAGE_SPECS)
