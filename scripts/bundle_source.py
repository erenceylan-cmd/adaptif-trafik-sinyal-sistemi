"""
Teslim dosyası: projenin tüm kaynak kodlarını tek bir .txt dosyasında birleştirir.

    python scripts/bundle_source.py 14        ->  14_kaynakkod.txt

Git'in takip ettiği dosyalardan kaynak kod ve yapılandırmalar alınır; ikili dosyalar
(png, gz) ve büyük üretilmiş veri dosyaları (SUMO ağı) yalnızca adıyla listelenir.
"""
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEXT_EXT = {".py", ".yml", ".yaml", ".sh", ".md", ".xml", ".json", ".txt", ".sql", ".example", ""}
TEXT_NAMES = {"Dockerfile", ".gitignore", ".gitattributes", ".env.example"}
MAX_BYTES = 200_000


def tracked_files():
    out = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
    if out.returncode != 0:
        sys.exit("git ls-files çalışmadı; betiği repo içinde çalıştırın.")
    return sorted(f for f in out.stdout.splitlines() if f.strip())


def main():
    if len(sys.argv) < 2:
        sys.exit("Kullanım: python scripts/bundle_source.py <grupNo>")
    group = sys.argv[1]
    out_path = os.path.join(ROOT, f"{group}_kaynakkod.txt")
    files = tracked_files()
    included, skipped = [], []
    for f in files:
        path = os.path.join(ROOT, f)
        name = os.path.basename(f)
        ext = os.path.splitext(name)[1].lower()
        if name == ".gitkeep":
            continue
        if (name in TEXT_NAMES or ext in TEXT_EXT) and os.path.getsize(path) <= MAX_BYTES:
            included.append(f)
        else:
            skipped.append(f)

    with open(out_path, "w", encoding="utf-8", newline="\n") as out:
        out.write(f"GRUP {group} - KAYNAK KODLAR\n")
        out.write("Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi\n")
        out.write("=" * 80 + "\n\nDOSYA LİSTESİ\n")
        for f in included:
            out.write(f"  {f}\n")
        out.write("\nİÇERİĞİ EKLENMEYEN (ikili veya üretilmiş veri) DOSYALAR\n")
        for f in skipped:
            out.write(f"  {f}\n")
        for f in included:
            with open(os.path.join(ROOT, f), encoding="utf-8", errors="replace") as src:
                content = src.read()
            out.write("\n\n" + "=" * 80 + f"\nDOSYA: {f}\n" + "=" * 80 + "\n")
            out.write(content if content.endswith("\n") else content + "\n")
    print(f"{out_path} oluşturuldu: {len(included)} dosya ({os.path.getsize(out_path) // 1024} KB)")


if __name__ == "__main__":
    main()
