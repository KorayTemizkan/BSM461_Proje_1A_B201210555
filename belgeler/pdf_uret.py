"""Rapor ve sunum Markdown kaynaklarından teslim PDF'lerini üretir.

    python belgeler/pdf_uret.py            # doldurulmamış ⟪…⟫ alanı ya da eksik görsel varsa durur
    python belgeler/pdf_uret.py --taslak   # yine de üretir (yalnız gözden geçirmek için; teslim edilmez)

Dosya adları yönergedeki gibidir: BSM461_Proje_<şube>_<grupkodu>.pdf ve …_sunum.pdf.
Kanıt bağlantıları `teslim` etiketine gider; değerlendirme yalnızca o commit üzerinden yapılır.
"""

import re
import sys
from pathlib import Path

from markdown import markdown
from weasyprint import CSS, HTML


KOK = Path(__file__).resolve().parent
DOSYA_ADI = "BSM461_Proje_1A_B201210555"
SAYFA = "<!-- sayfa -->"
DEPO_DOSYALARI = "https://github.com/KorayTemizkan/BSM461_Proje_1A_B201210555/blob/teslim/"
ISARET = re.compile(r"⟪[^⟫]+⟫")
GORSEL = re.compile(r"!\[[^\]]*\]\(([^)\s]+)\)")


def kontrol(kaynak):
    govde = (KOK / kaynak).read_text(encoding="utf-8")
    sorunlar = [f"{kaynak}: doldurulmamış alan {isaret}" for isaret in sorted(set(ISARET.findall(govde)))]
    for yol in GORSEL.findall(govde):
        if not yol.startswith("http") and not (KOK / yol).resolve().exists():
            sorunlar.append(f"{kaynak}: görsel yok → {yol}")
    return sorunlar


def pdf_uret(kaynak, hedef):
    govde = (KOK / kaynak).read_text(encoding="utf-8")
    sinif = "sunum" if kaynak == "sunum.md" else "rapor"
    bolumler = [markdown(bolum.strip(), extensions=["tables", "extra"]) for bolum in govde.split(SAYFA)]
    icerik = "\n".join(f"<section>\n{bolum}\n</section>" for bolum in bolumler)
    icerik = re.sub(r'(<a href=")\.\./', lambda eslesme: eslesme[1] + DEPO_DOSYALARI, icerik)
    belge = (
        '<!doctype html><html lang="tr"><meta charset="utf-8">'
        f'<title>{DOSYA_ADI} · {sinif}</title>'
        f'<body class="{sinif}">{icerik}</body></html>'
    )
    HTML(string=belge, base_url=KOK).write_pdf(KOK / hedef, stylesheets=[CSS(KOK / "baski.css")])


if __name__ == "__main__":
    sorunlar = kontrol("rapor.md") + kontrol("sunum.md")
    if sorunlar and "--taslak" not in sys.argv:
        print("PDF üretilmedi. Önce bunları tamamlayın (yalnız göz atmak için: --taslak):")
        print("\n".join(f"  • {s}" for s in sorunlar))
        sys.exit(1)
    pdf_uret("rapor.md", f"{DOSYA_ADI}.pdf")
    pdf_uret("sunum.md", f"{DOSYA_ADI}_sunum.pdf")
    print(f"✓ {DOSYA_ADI}.pdf ve {DOSYA_ADI}_sunum.pdf" + (" (TASLAK: eksikler var)" if sorunlar else ""))
