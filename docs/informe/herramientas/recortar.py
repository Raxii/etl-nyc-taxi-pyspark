"""Recorta el blanco sobrante de las capturas de Edge y las guarda en imagenes/."""
import sys
from pathlib import Path
from PIL import Image, ImageChops

src, dst = Path(sys.argv[1]), Path(sys.argv[2])
for f in sorted(src.glob("cap_*.png")):
    im = Image.open(f).convert("RGB")
    bbox = ImageChops.difference(im, Image.new("RGB", im.size, "white")).getbbox()
    if bbox:
        m = 16
        im = im.crop((max(0, bbox[0] - m), max(0, bbox[1] - m), min(im.width, bbox[2] + m), min(im.height, bbox[3] + m)))
    im.save(dst / f.name)
    print(f.name, im.size)
