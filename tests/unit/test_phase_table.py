from typing import Any

import pytest

from smartflow.control.phase_table import PhaseTable, phase_tables_from_net, transition_states


def test_transition_yellow_then_red_for_losing_links() -> None:
    assert transition_states("GGrr", "rrGG") == ("yyrr", "rrrr")


def test_transition_keeps_links_green_in_both_with_lower_priority() -> None:
    assert transition_states("Ggrr", "GGGr") is None
    assert transition_states("GGrr", "gGrr") is None
    assert transition_states("GgGr", "gGrG") == ("ggyr", "ggrr")


def test_transition_requires_same_length() -> None:
    with pytest.raises(ValueError):
        transition_states("Gr", "GGr")


def test_phase_table_rejects_yellow_phase() -> None:
    with pytest.raises(ValueError):
        PhaseTable("T", ((("a", "b"),), (("c", "d"),)), ("Gy",), frozenset())


def test_phase_table_phase_links_and_lanes() -> None:
    table = PhaseTable(
        "T",
        ((("a_0", "x_0"),), (("a_1", "y_0"),), (("b_0", "z_0"),)),
        ("GGr", "rrG"),
        frozenset({(0, 2)}),
    )
    assert table.phase_links == ((0, 1), (2,))
    assert table.phase_in_lanes(0) == ("a_0", "a_1")
    assert table.are_foes(2, 0)
    assert not table.are_foes(0, 1)


def test_grid_tables(grid_net: Any) -> None:
    tables = phase_tables_from_net(grid_net)
    assert sorted(tables) == ["A0", "A1", "A2", "B0", "B1", "B2", "C0", "C1", "C2"]
    b1 = tables["B1"]
    assert b1.n_links == 16
    assert b1.green_phases == ("GGGgrrrrGGGgrrrr", "rrrrGGGgrrrrGGGg")
    # Không có 2 link G xung đột trong cùng pha của program mặc định.
    for state in b1.green_phases:
        g = [i for i, c in enumerate(state) if c == "G"]
        assert not any(b1.are_foes(i, j) for i in g for j in g if i < j)
    # Đi thẳng từ bắc (B2B1) xung đột với đi thẳng từ đông (C1B1).
    north_straight = next(i for i, ls in enumerate(b1.links) if ("B2B1_0", "B1B0_0") in ls)
    east_straight = next(i for i, ls in enumerate(b1.links) if ("C1B1_0", "B1A1_0") in ls)
    assert b1.are_foes(north_straight, east_straight)
