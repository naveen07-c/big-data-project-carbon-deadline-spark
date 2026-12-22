"""Acceptance tests for telemetry.rapl_reader (BD-01 Lane B, task B-01-rapl-reader).

All sysfs access is mocked under pytest ``tmp_path`` — never the real /sys.
"""
import pytest

from telemetry.rapl_reader import RaplReader


def write_domain(base, name, energy_uj, max_range_uj):
    d = base / name
    d.mkdir(parents=True)
    (d / "energy_uj").write_text(f"{energy_uj}\n", encoding="ascii")
    (d / "max_energy_range_uj").write_text(f"{max_range_uj}\n", encoding="ascii")
    return d


@pytest.fixture()
def fake_powercap(tmp_path):
    """Mock powercap tree: package + two subdomains + non-RAPL noise."""
    base = tmp_path / "powercap"
    base.mkdir()
    write_domain(base, "intel-rapl:0", 1_000_000, 262_143_999_999)   # pkg
    write_domain(base, "intel-rapl:0:0", 400_000, 131_071_999_999)   # core
    write_domain(base, "intel-rapl:0:1", 250_000, 131_071_999_999)   # dram/uncore
    # Non-RAPL entries that must be ignored by domains().
    (base / "acpi_thermal").mkdir()
    (base / "intel-rapl-mmio:0").mkdir()
    return base


# ---------------------------------------------------------------------------
# domains() discovery
# ---------------------------------------------------------------------------


def test_domains_discovers_rapl_dirs_sorted(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    assert reader.domains() == ["intel-rapl:0", "intel-rapl:0:0", "intel-rapl:0:1"]


def test_domains_ignores_non_rapl_entries(tmp_path):
    base = tmp_path / "pc"
    base.mkdir()
    write_domain(base, "intel-rapl:0", 0, 100)
    (base / "intel-rapl-mmio:0").mkdir()
    (base / "acpi").mkdir()
    reader = RaplReader(base_dir=str(base))
    assert reader.domains() == ["intel-rapl:0"]


def test_domains_missing_base_dir_raises(tmp_path):
    reader = RaplReader(base_dir=str(tmp_path / "nope"))
    with pytest.raises(FileNotFoundError):
        reader.domains()


def test_no_real_sys_read_at_construction():
    # Constructing with the default base_dir must not touch the filesystem.
    reader = RaplReader()
    assert reader.base_dir == "/sys/class/powercap"


# ---------------------------------------------------------------------------
# read_energy_uj
# ---------------------------------------------------------------------------


def test_read_energy_uj_returns_int(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    val = reader.read_energy_uj("intel-rapl:0")
    assert isinstance(val, int)
    assert val == 1_000_000
    assert reader.read_energy_uj("intel-rapl:0:1") == 250_000


def test_read_energy_uj_missing_domain_raises(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    with pytest.raises(FileNotFoundError):
        reader.read_energy_uj("intel-rapl:9")


def test_read_energy_uj_missing_counter_file_raises(tmp_path):
    base = tmp_path / "pc"
    (base / "intel-rapl:0").mkdir(parents=True)
    (base / "intel-rapl:0" / "max_energy_range_uj").write_text("100\n")
    reader = RaplReader(base_dir=str(base))
    with pytest.raises(FileNotFoundError):
        reader.read_energy_uj("intel-rapl:0")


def test_read_energy_uj_non_integer_content_raises(tmp_path):
    base = tmp_path / "pc"
    d = write_domain(base, "intel-rapl:0", 0, 100)
    (d / "energy_uj").write_text("not-a-number\n", encoding="ascii")
    reader = RaplReader(base_dir=str(base))
    with pytest.raises(ValueError):
        reader.read_energy_uj("intel-rapl:0")


# ---------------------------------------------------------------------------
# energy_uj_since: plain delta and wraparound
# ---------------------------------------------------------------------------


def test_energy_uj_since_simple_delta(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    d = fake_powercap / "intel-rapl:0"
    (d / "energy_uj").write_text("1500000\n")
    # 1_500_000 - 1_000_000 = 500_000 uJ
    assert reader.energy_uj_since(1_000_000, "intel-rapl:0") == 500_000


def test_energy_uj_since_wraparound_uses_file_max_range(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    d = fake_powercap / "intel-rapl:0"
    start = 262_143_999_000          # near the file's max range
    (d / "energy_uj").write_text("500000\n")
    max_range = 262_143_999_999
    # delta = current + max_range - start
    expected = 500_000 + max_range - start
    assert expected > 0
    assert reader.energy_uj_since(start, "intel-rapl:0") == expected


def test_energy_uj_since_explicit_max_range_override(fake_powercap):
    # Override wins: build a tree whose file max_range would give a different
    # (wrong) answer.
    reader = RaplReader(base_dir=str(fake_powercap))
    d = fake_powercap / "intel-rapl:0"
    (d / "energy_uj").write_text("100\n")
    start = 900
    # With override 1000: delta = 100 + 1000 - 900 = 200.
    # File max_range (262143999999) would give a hugely different value.
    assert reader.energy_uj_since(start, "intel-rapl:0", max_range_uj=1000) == 200


def test_energy_uj_since_missing_max_range_file_raises(tmp_path):
    base = tmp_path / "pc"
    d = base / "intel-rapl:0"
    d.mkdir(parents=True)
    (d / "energy_uj").write_text("5\n")  # no max_energy_range_uj
    reader = RaplReader(base_dir=str(base))
    # No wrap here (5 >= 0), but the impl still requires the max-range file.
    with pytest.raises(FileNotFoundError):
        reader.energy_uj_since(0, "intel-rapl:0")


def test_energy_uj_since_invalid_override_raises(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    with pytest.raises(ValueError):
        reader.energy_uj_since(0, "intel-rapl:0", max_range_uj=-5)


# ---------------------------------------------------------------------------
# power_w
# ---------------------------------------------------------------------------


def test_power_w_first_call_returns_zero_baseline(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    assert reader.power_w("intel-rapl:0", 1.0) == 0.0


def test_power_w_math_uj_to_joules_per_second(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    reader.power_w("intel-rapl:0", 1.0)  # baseline
    d = fake_powercap / "intel-rapl:0"
    # 20 J over 4 s = 5 W  -> 20_000_000 uJ delta
    (d / "energy_uj").write_text(str(reader.read_energy_uj("intel-rapl:0") + 20_000_000))
    w = reader.power_w("intel-rapl:0", 4.0)
    assert w == pytest.approx(5.0)


def test_power_w_wraparound(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    d = fake_powercap / "intel-rapl:0"
    max_range = 262_143_999_999
    (d / "energy_uj").write_text(str(max_range - 10_000_000))
    reader.power_w("intel-rapl:0", 1.0)  # baseline near max
    (d / "energy_uj").write_text("5000000\n")  # wrapped
    # delta = 5e6 + (max_range - (max_range - 1e7)) = 15e6 uJ = 15 J over 3 s
    w = reader.power_w("intel-rapl:0", 3.0)
    assert w == pytest.approx(5.0)


def test_power_w_updates_baseline_between_calls(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    d = fake_powercap / "intel-rapl:0"
    reader.power_w("intel-rapl:0", 1.0)
    (d / "energy_uj").write_text("2000000\n")
    assert reader.power_w("intel-rapl:0", 1.0) == pytest.approx(1.0)  # 1 J / 1 s
    # No further change -> 0 W
    assert reader.power_w("intel-rapl:0", 1.0) == pytest.approx(0.0)


def test_power_w_missing_domain_raises(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    with pytest.raises(FileNotFoundError):
        reader.power_w("intel-rapl:7", 1.0)


def test_power_w_nonpositive_elapsed_raises(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    with pytest.raises(ValueError):
        reader.power_w("intel-rapl:0", 0.0)
    with pytest.raises(ValueError):
        reader.power_w("intel-rapl:0", -1.0)


def test_power_w_independent_per_domain(fake_powercap):
    reader = RaplReader(base_dir=str(fake_powercap))
    reader.power_w("intel-rapl:0", 1.0)
    # dram domain still on its baseline-only first call
    assert reader.power_w("intel-rapl:0:1", 1.0) == 0.0