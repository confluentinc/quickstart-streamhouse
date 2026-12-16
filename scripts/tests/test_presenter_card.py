import pytest

from scripts import presenter_card


def test_card_points_at_the_board_and_its_setup_page(tmp_path):
    (tmp_path / "tmp").mkdir()
    (tmp_path / "tmp" / "always-on-card.env").write_text(
        "ALWAYS_ON_APP_URL='https://board.example/'\nALWAYS_ON_APP_PASSWORD='pw'\n", encoding="utf-8"
    )
    values = presenter_card.card_values(tmp_path)
    assert values == {
        "Flight board": "https://board.example",
        "Presenter setup": "https://board.example/presenter",
        "Password": "pw",
    }
    assert "Presenter setup  https://board.example/presenter" in presenter_card.render(values)


def test_card_needs_an_always_on_deploy(tmp_path):
    with pytest.raises(SystemExit, match="deploy the always-on demo first"):
        presenter_card.card_values(tmp_path)
