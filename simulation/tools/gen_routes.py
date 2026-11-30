"""Sinh routes.rou.xml cho 1 scenario + seed (SPEC §4.4). Dùng: python simulation/tools/gen_routes.py rush_hour 1 <out_dir>"""

import argparse
from pathlib import Path

from smartflow.sim.demand import build_routes
from smartflow.sim.netbuild import build_network
from smartflow.sim.scenario import load_scenario

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario")
    parser.add_argument("seed", type=int)
    parser.add_argument("out_dir", type=Path)
    args = parser.parse_args()
    cfg = load_scenario(args.scenario)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    print(build_routes(cfg, build_network(cfg.network).net, args.seed, args.out_dir))
