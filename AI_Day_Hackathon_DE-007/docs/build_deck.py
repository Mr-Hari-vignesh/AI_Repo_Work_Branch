"""Builds the hackathon deck from deck_content.json.  Run: uv run --with python-pptx python build_deck.py"""
import json, os
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor

HERE = os.path.dirname(os.path.abspath(__file__))
ORANGE, DARK, GREY = RGBColor(0xE0, 0x6A, 0x1B), RGBColor(0x22, 0x22, 0x22), RGBColor(0x66, 0x66, 0x66)
c = json.load(open(os.path.join(HERE, "deck_content.json"), encoding="utf-8"))

prs = Presentation()
prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
blank = prs.slide_layouts[6]


def text(slide, x, y, w, h, txt, size, color=DARK, bold=False):
    tf = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h)).text_frame
    tf.word_wrap = True
    for i, line in enumerate(txt if isinstance(txt, list) else [txt]):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.text = line
        p.font.size, p.font.bold, p.font.color.rgb = Pt(size), bold, color
        p.space_after = Pt(6)


def slide(kicker, title, bullets, has_image=False):
    s = prs.slides.add_slide(blank)
    bar = s.shapes.add_shape(1, Inches(0.5), Inches(0.45), Inches(0.12), Inches(0.9))
    bar.fill.solid(); bar.fill.fore_color.rgb = ORANGE; bar.line.fill.background()
    text(s, 0.8, 0.35, 12, 0.4, kicker.upper(), 12, ORANGE, True)
    text(s, 0.8, 0.7, 12, 0.8, title, 30, DARK, True)
    text(s, 0.8, 1.6, 11.8, 2.0 if has_image else 5.2, [f"• {b}" for b in bullets], 15 if has_image else 18)
    text(s, 0.8, 7.0, 12, 0.3, f"{c['use_case']}  |  {c['participant']}  |  Diggibyte AI Day Hackathon 2026", 10, GREY)
    return s


t = prs.slides.add_slide(blank)
text(t, 0.8, 2.2, 12, 0.5, "AI DAY HACKATHON  |  DIGGIBYTE", 14, ORANGE, True)
text(t, 0.8, 2.8, 12, 1.5, c["title"], 40, DARK, True)
text(t, 0.8, 4.4, 12, 0.6, f"{c['use_case']}  ·  {c['industry']}  ·  {c['participant']}", 18, GREY)

for sl in c["slides"]:
    img = sl.get("image") and os.path.join(HERE, sl["image"])
    has_img = bool(img and os.path.exists(img))
    full = has_img and not sl["bullets"]
    s = slide(sl["kicker"], sl["title"], sl["bullets"], has_img)
    if has_img:
        top, max_h = (1.5, 5.45) if full else (3.35, 3.55)
        pic = s.shapes.add_picture(img, Inches(0.8), Inches(top), height=Inches(max_h))
        if pic.width > Inches(12.3 if full else 11.8):
            ratio = Inches(12.3 if full else 11.8) / pic.width
            pic.width, pic.height = int(pic.width * ratio), int(pic.height * ratio)
        pic.left = int((prs.slide_width - pic.width) / 2)

out = os.path.join(HERE, c.get("output", "Hackathon_Presentation.pptx"))
prs.save(out)
print("saved", out)


