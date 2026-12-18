"""
OSM verisinden SUMO ağını ve sinyal programlarını üretir.

    python sumo/build_network.py sumo/build_config.yaml

Gereksinim: SUMO kurulu olmalı (netconvert komutu ve SUMO_HOME/tools içindeki sumolib).

Adımlar
1. OSM düzeltme: ana arteri boylam aralığına kırp, yanlış etiketli kavşak kollarını düzelt
2. netconvert (1. geçiş): servis yollarına binek araç izni veren özel tip dosyasıyla tüm ağ
3. Budama: ana arter + ışıklı kavşaklara bağlanan yan yolların ilk ~80 m'si
4. netconvert (2. geçiş): budanmış ağ, zorunlu ışıklı kavşaklar, statik sinyaller
5. Sinyal programları: her kavşak için normal / main_priority / side_priority
6. Kavşak eşlemesi: K1..Kn -> SUMO tls ID (batıdan doğuya)
"""
import gzip
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

import yaml

sys.path.append(os.path.join(os.environ.get("SUMO_HOME", ""), "tools"))
try:
    import sumolib  # noqa: E402
except ImportError:  # pip ile kurulmuş SUMO (eclipse-sumo paketi)
    import sumo  # noqa: F401
    import sumolib  # noqa: E402

YELLOW = 3


def sumo_home():
    home = os.environ.get("SUMO_HOME")
    if not home:
        import sumo
        home = sumo.SUMO_HOME
    return home


def open_text(path):
    return gzip.open(path, "rt", encoding="utf-8") if path.endswith(".gz") else open(path, encoding="utf-8")


# ---------------------------------------------------------------- 1. OSM düzeltme
def fix_osm(cfg, out_path):
    tree = ET.parse(open_text(cfg["osm_file"]))
    root = tree.getroot()
    lon = {n.get("id"): float(n.get("lon")) for n in root.findall("node")}
    lo, hi = cfg["corridor_lon_range"]
    promote = set(cfg.get("promote_ways", []))
    for way in root.findall("way"):
        tags = {t.get("k"): t for t in way.findall("tag")}
        name = tags.get("name")
        if name is not None and name.get("v") == cfg["corridor_name"]:
            for nd in list(way.findall("nd")):
                if not (lo <= lon.get(nd.get("ref"), lo) <= hi):
                    way.remove(nd)
        if way.get("id") in promote and "service" in tags:
            way.remove(tags["service"])
    tree.write(out_path, encoding="utf-8", xml_declaration=True)


# ---------------------------------------------------------------- 2. tip dosyası
def make_typemap(cfg, out_path):
    src = os.path.join(sumo_home(), "data", "typemap", "osmNetconvert.typ.xml")
    root = ET.parse(src).getroot()
    for t in root.findall("type"):
        if t.get("id") == "highway.service":
            t.set("allow", "passenger delivery pedestrian bicycle")
        if t.get("id") in cfg.get("type_speeds", {}):
            t.set("speed", str(cfg["type_speeds"][t.get("id")]))
    discard = ET.SubElement(root, "type", {"id": "highway.service|parking_aisle", "discard": "true"})
    discard.tail = "\n"
    ET.ElementTree(root).write(out_path, encoding="utf-8", xml_declaration=True)


def netconvert(args):
    cmd = ["netconvert", "--no-warnings", "true"] + args
    print(">", " ".join(cmd))
    subprocess.run(cmd, check=True)


# ---------------------------------------------------------------- 3. budama
def corridor_junctions(net, cfg, tls_only=True):
    name = cfg["corridor_name"]
    force = set(cfg.get("force_tls_osm_nodes", []))
    result = []
    for node in net.getNodes():
        on_corridor = any(e.getName() == name for e in node.getIncoming())
        has_side = any(e.getName() != name for e in node.getIncoming() + node.getOutgoing())
        ids = set(re.split(r"[_]", node.getID()))
        forced = bool(ids & force)
        is_tls = node.getType().startswith("traffic_light")
        if on_corridor and has_side and (forced or is_tls or not tls_only):
            result.append(node)
    return result


def prune(net, cfg):
    name = cfg["corridor_name"]
    depth = cfg.get("side_road_depth_m", 80)
    keep = {e.getID() for e in net.getEdges() if e.getName() == name}

    def walk(edge, forward):
        stack = [(edge, depth)]
        while stack:
            e, budget = stack.pop()
            if e.getID() in keep or e.getName() == name:
                continue
            keep.add(e.getID())
            budget -= e.getLength()
            if budget > 0:
                nxt = e.getToNode().getOutgoing() if forward else e.getFromNode().getIncoming()
                stack.extend((n, budget) for n in nxt)

    for node in corridor_junctions(net, cfg):
        for e in node.getIncoming():
            walk(e, False)
        for e in node.getOutgoing():
            walk(e, True)
    return keep


# ---------------------------------------------------------------- 5. sinyal programları
def build_programs(net, cfg, out_path):
    name = cfg["corridor_name"]
    tls_list = []
    for tls in net.getTrafficLights():
        node = tls.getConnections()[0][0].getEdge().getToNode()
        if any(e.getName() == name for e in node.getIncoming()):
            tls_list.append((node.getCoord()[0], tls))
    tls_list.sort(key=lambda t: t[0])  # batıdan doğuya

    root = ET.Element("additional")
    mapping = []
    for i, (_, tls) in enumerate(tls_list, start=1):
        base = list(tls.getPrograms().values())[0]
        phases = base.getPhases()
        n_links = len(phases[0].state)
        is_main = [False] * n_links
        for in_lane, _, idx in tls.getConnections():
            is_main[idx] = in_lane.getEdge().getName() == name

        def score(state, want_main):
            return sum(1 for k, s in enumerate(state) if s in "Gg" and is_main[k] == want_main)

        greens = [k for k, p in enumerate(phases) if "y" not in p.state and any(c in "Gg" for c in p.state)]
        main_ph = max(greens, key=lambda k: score(phases[k].state, True) - score(phases[k].state, False))
        side_ph = max((k for k in greens if k != main_ph), key=lambda k: score(phases[k].state, False))

        # SUMO en son yüklenen programı aktif yapar: "normal" en sona yazılır
        ordered = sorted(cfg["programs"].items(), key=lambda kv: kv[0] == "normal")
        for prog_id, d in ordered:
            el = ET.SubElement(root, "tlLogic", {"id": tls.getID(), "type": "static",
                                                 "programID": prog_id, "offset": "0"})
            for k, p in enumerate(phases):
                if k == main_ph:
                    dur = d["main"]
                elif k == side_ph:
                    dur = d["side"]
                elif "y" in p.state:
                    dur = YELLOW
                else:
                    dur = p.duration
                ET.SubElement(el, "phase", {"duration": str(dur), "state": p.state})
        mapping.append({"id": f"K{i}", "tls_id": tls.getID()})

    ET.indent(root)
    ET.ElementTree(root).write(out_path, encoding="utf-8", xml_declaration=True)
    return mapping


def main(config_path):
    cfg = yaml.safe_load(open(config_path, encoding="utf-8"))
    out = cfg["output_dir"]
    os.makedirs(out, exist_ok=True)
    tmp = os.path.join(out, "_build")
    os.makedirs(tmp, exist_ok=True)

    osm_fixed = os.path.join(tmp, "fixed.osm.xml")
    typemap = os.path.join(tmp, "typemap.typ.xml")
    pass1 = os.path.join(tmp, "pass1.net.xml")
    keep_file = os.path.join(tmp, "keep_edges.txt")
    net_file = os.path.join(out, "network.net.xml")
    add_file = os.path.join(out, "tls_programs.add.xml")

    fix_osm(cfg, osm_fixed)
    make_typemap(cfg, typemap)
    netconvert(["--type-files", typemap, "--osm-files", osm_fixed, "-o", pass1,
                "--output.street-names", "true", "--output.original-names", "true",
                "--geometry.remove", "true", "--junctions.join", "true",
                "--tls.discard-simple", "true", "--tls.join", "true", "--tls.guess-signals", "true",
                "--tls.default-type", "static", "--keep-edges.by-vclass", "passenger",
                "--remove-edges.isolated", "true"])

    net1 = sumolib.net.readNet(pass1)
    keep = prune(net1, cfg)
    open(keep_file, "w").write("\n".join(sorted(keep)))
    forced = [n.getID() for n in corridor_junctions(net1, cfg)
              if set(n.getID().split("_")) & set(cfg.get("force_tls_osm_nodes", []))]

    args = ["-s", pass1, "-o", net_file, "--keep-edges.input-file", keep_file,
            "--remove-edges.isolated", "true", "--geometry.remove", "true",
            "--tls.default-type", "static", "--output.street-names", "true"]
    if forced:
        args += ["--tls.set", ",".join(forced)]
    netconvert(args)

    net2 = sumolib.net.readNet(net_file, withPrograms=True)
    mapping = build_programs(net2, cfg, add_file)

    print(f"\nAğ: {net_file}  ({len(net2.getEdges())} yol, {len(net2.getNodes())} düğüm)")
    print(f"Sinyal programları: {add_file}")
    print("Kavşak eşlemesi (config/junctions.yaml):")
    for m in mapping:
        print(f"  - id: {m['id']}\n    tls_id: \"{m['tls_id']}\"")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "sumo/build_config.yaml")
