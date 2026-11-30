"""The Anomaly panel and the AI Pit Strategist describe the same lap, so ANOMALY and PIT NOW show together."""

from scripts.pit_decisions.pitwall.state import RaceState


def _car_state(lap, anomaly=False):
    return {"car_number": 88, "lap": lap, "anomaly_tire_temp_fl": anomaly, "tire_temp_fl_c": 145.0 if anomaly else 96.0}


def test_anomaly_panel_shows_the_lap_of_the_latest_decision():
    state = RaceState()
    for lap, anomaly in ((23, False), (24, True), (25, False)):
        state.update_car_state(_car_state(lap, anomaly))
    state.add_decision({"lap": 24, "suggestion": "PIT NOW"})
    shown = state.snapshot()["car_state"]
    assert shown["lap"] == 24 and shown["anomaly_tire_temp_fl"] is True


def test_before_any_decision_the_anomaly_panel_shows_the_newest_lap():
    state = RaceState()
    for lap in (1, 2, 3):
        state.update_car_state(_car_state(lap))
    assert state.snapshot()["car_state"]["lap"] == 3


def test_a_decision_for_a_lap_not_kept_falls_back_to_the_newest_lap():
    state = RaceState()
    state.update_car_state(_car_state(30))
    state.add_decision({"lap": 2, "suggestion": "STAY OUT"})
    assert state.snapshot()["car_state"]["lap"] == 30


def test_a_stalled_agent_doesnt_freeze_the_anomaly_panel():
    """pit_decisions stopped at lap 20 while car_state carries on: show the newest lap, not lap 20 forever."""
    state = RaceState()
    for lap in range(18, 31):
        state.update_car_state(_car_state(lap))
    state.add_decision({"lap": 20, "suggestion": "PIT SOON"})
    assert state.snapshot()["car_state"]["lap"] == 30


def test_a_new_race_shows_its_own_lap_not_the_last_race():
    state = RaceState()
    state.update_car_state(_car_state(60))
    state.add_decision({"lap": 60, "suggestion": "STAY OUT"})
    state.update_car_state(_car_state(1))  # the race repeats
    assert state.snapshot()["car_state"]["lap"] == 1
