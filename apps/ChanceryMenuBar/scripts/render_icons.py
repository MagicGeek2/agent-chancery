#!/usr/bin/env python3
"""Render crisp high-DPI brand & menu-bar PNG assets from canonical SVG sources.

Run from anywhere; writes into `Sources/ChanceryMenuBar/Resources/Icons/`.
Requires `rsvg-convert` (`brew install librsvg`) and Pillow (optional, only for
optical bounding-box centering & app brand icon crop).
"""

from __future__ import annotations

import pathlib
import re
import subprocess
import tempfile
from PIL import Image, ImageDraw

PKG_DIR = pathlib.Path(__file__).resolve().parent.parent
SRC_DIR = PKG_DIR / "Resources" / "IconSources"
OUT_DIR = PKG_DIR / "Sources" / "ChanceryMenuBar" / "Resources" / "Icons"
APP_ICON_PNG = PKG_DIR / "Resources" / "AppIcon.icon" / "Assets" / "ChanceryAstrolabe.png"


def render_svg_to_png(svg_text: str, out_path: pathlib.Path, size: int) -> None:
    with tempfile.NamedTemporaryFile("w", suffix=".svg", encoding="utf-8") as tmp:
        tmp.write(svg_text)
        tmp.flush()
        subprocess.run(
            ["rsvg-convert", "-w", str(size), "-h", str(size), "-a", tmp.name, "-o", str(out_path)],
            check=True,
        )


def center_optically(png_path: pathlib.Path, canvas_size: int = 128, fill_ratio: float = 0.84) -> None:
    """Normalize visual padding so every brand logo shares consistent optical weight."""
    im = Image.open(png_path).convert("RGBA")
    bbox = im.getbbox()
    if not bbox:
        return
    cropped = im.crop(bbox)
    target = int(round(canvas_size * fill_ratio))
    scale = min(target / cropped.width, target / cropped.height)
    new_w = max(1, int(round(cropped.width * scale)))
    new_h = max(1, int(round(cropped.height * scale)))
    resized = cropped.resize((new_w, new_h), Image.Resampling.LANCZOS)
    canvas = Image.new("RGBA", (canvas_size, canvas_size), (0, 0, 0, 0))
    offset = ((canvas_size - new_w) // 2, (canvas_size - new_h) // 2)
    canvas.paste(resized, offset, resized)
    canvas.save(png_path, optimize=True)


def clean_codex_svg(raw: str) -> str:
    """Strip the opaque white square from LobeHub's codex-color.svg and back `>_` with crisp white."""
    # Remove the outer white rounded square path.
    cleaned = re.sub(
        r'<path d="M19\.503 0H4\.496[^"]*" fill="#fff"></path>',
        "",
        raw,
    )
    # Place a subtle crisp white backing behind the `>_` terminal glyph cutouts (inside the cloud body),
    # matching OpenAI's official Codex app icon on both light and dark surfaces.
    white_backing = (
        '<rect x="6.6" y="8.4" width="10.4" height="7.4" rx="2.0" fill="#FFFFFF" fill-opacity="0.96"/>'
    )
    cleaned = cleaned.replace("</title>", "</title>" + white_backing, 1)
    return cleaned


def build_brand_icons() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Codex (official cloud-prompt mark, transparent background + crisp white >_)
    codex_raw = (SRC_DIR / "codex-color.svg").read_text(encoding="utf-8")
    codex_svg = clean_codex_svg(codex_raw)
    codex_out = OUT_DIR / "brand-codex.png"
    render_svg_to_png(codex_svg, codex_out, 256)
    center_optically(codex_out, canvas_size=128, fill_ratio=0.88)

    # 2. Antigravity (official Google Antigravity rainbow A-mark)
    agy_svg = (SRC_DIR / "antigravity-color.svg").read_text(encoding="utf-8")
    agy_out = OUT_DIR / "brand-agy.png"
    render_svg_to_png(agy_svg, agy_out, 256)
    center_optically(agy_out, canvas_size=128, fill_ratio=0.84)

    # 3. Kimi (official K + blue droplet; explicit Light & Dark variants for crisp contrast)
    kimi_raw = (SRC_DIR / "kimi-color.svg").read_text(encoding="utf-8")
    kimi_light = kimi_raw.replace('fill="currentColor"', 'fill="#12151C"')
    kimi_dark = kimi_raw.replace('fill="currentColor"', 'fill="#F4F6FA"').replace(
        'fill="#1783FF"', 'fill="#3A96FF"'
    )
    for suffix, svg_text in [("light", kimi_light), ("dark", kimi_dark)]:
        out = OUT_DIR / f"brand-kimi-{suffix}.png"
        render_svg_to_png(svg_text, out, 256)
        center_optically(out, canvas_size=128, fill_ratio=0.82)

    # 4. DeepSeek (official blue whale; slightly lifted luminance in Dark mode)
    dsh_raw = (SRC_DIR / "deepseek-color.svg").read_text(encoding="utf-8")
    dsh_dark = dsh_raw.replace('fill="#4D6BFE"', 'fill="#6C87FF"')
    for suffix, svg_text in [("light", dsh_raw), ("dark", dsh_dark)]:
        out = OUT_DIR / f"brand-dsh-{suffix}.png"
        render_svg_to_png(svg_text, out, 256)
        center_optically(out, canvas_size=128, fill_ratio=0.90)

    # 5. Claude (official terracotta starburst)
    claude_raw = (SRC_DIR / "claude-color.svg").read_text(encoding="utf-8")
    claude_out = OUT_DIR / "brand-claude.png"
    render_svg_to_png(claude_raw, claude_out, 256)
    center_optically(claude_out, canvas_size=128, fill_ratio=0.86)

    # 6. Gemini (official 4-point rainbow star)
    gemini_raw = (SRC_DIR / "gemini-color.svg").read_text(encoding="utf-8")
    gemini_out = OUT_DIR / "brand-gemini.png"
    render_svg_to_png(gemini_raw, gemini_out, 256)
    center_optically(gemini_out, canvas_size=128, fill_ratio=0.86)

    # 7. OpenAI (official blossom; explicit Light & Dark variants)
    openai_raw = (SRC_DIR / "openai.svg").read_text(encoding="utf-8")
    openai_light = openai_raw.replace('fill="currentColor"', 'fill="#12151C"')
    openai_dark = openai_raw.replace('fill="currentColor"', 'fill="#F4F6FA"')
    for suffix, svg_text in [("light", openai_light), ("dark", openai_dark)]:
        out = OUT_DIR / f"brand-openai-{suffix}.png"
        render_svg_to_png(svg_text, out, 256)
        center_optically(out, canvas_size=128, fill_ratio=0.86)

    # 8. Bespoke macOS menu bar template icon (@1x 18px, @2x 36px)
    mb_svg = (SRC_DIR / "menubar-astrolabe-template.svg").read_text(encoding="utf-8")
    render_svg_to_png(mb_svg, OUT_DIR / "menubar-astrolabe.png", 18)
    render_svg_to_png(mb_svg, OUT_DIR / "menubar-astrolabe@2x.png", 36)

    # 9. Tight-cropped crisp in-app Chancery brand squircle (256px) from AppIcon master
    if APP_ICON_PNG.exists():
        master = Image.open(APP_ICON_PNG).convert("RGBA").resize((256, 256), Image.Resampling.LANCZOS)
        mask = Image.new("L", (256, 256), 0)
        draw = ImageDraw.Draw(mask)
        draw.rounded_rectangle([0, 0, 255, 255], radius=58, fill=255)
        out_brand = Image.new("RGBA", (256, 256), (0, 0, 0, 0))
        out_brand.paste(master, (0, 0), mask)
        # Subtle top glass rim highlight
        rim = Image.new("RGBA", (256, 256), (0, 0, 0, 0))
        rdraw = ImageDraw.Draw(rim)
        rdraw.rounded_rectangle([1, 1, 254, 254], radius=57, outline=(225, 238, 255, 58), width=2)
        out_brand = Image.alpha_composite(out_brand, rim)
        out_brand.save(OUT_DIR / "brand-chancery.png", optimize=True)


if __name__ == "__main__":
    build_brand_icons()
    for p in sorted(OUT_DIR.glob("*.png")):
        im = Image.open(p)
        print(f"Generated {p.name:28s} {im.size[0]}x{im.size[1]} ({p.stat().st_size} B)")
