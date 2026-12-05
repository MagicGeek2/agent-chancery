"""Refresh the checked-in skill and references using the project interpreter.

Run .venv/bin/python resources/skills/agent-chancery/generate.py from the checkout.
"""

from pathlib import Path

from chancery.guide import REFERENCE_SECTIONS, render_reference, render_skill


def main():
    skill = Path(__file__).resolve().parent
    files = {skill / "SKILL.md": render_skill()}
    for name in REFERENCE_SECTIONS:
        reference = skill / "references" / name
        files[reference] = render_reference(name, reference.read_bytes().decode("utf-8"))
    for path, text in files.items():
        path.write_bytes(text.encode("utf-8"))


if __name__ == "__main__":
    main()
