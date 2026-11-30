"""Build network + detectors (= `smartflow net build`). Dùng: python simulation/tools/build_network.py grid3x3 [--force]"""

import argparse

from smartflow.sim.netbuild import build_network

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("network")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    print(build_network(args.network, force=args.force).net)
