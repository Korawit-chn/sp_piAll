"""One UUID per physical Pi, and one UID per sensor."""

import json
import os
import shutil
import uuid
from contextlib import contextmanager
from pathlib import Path

try:
    import fcntl
except ImportError:          # not Linux: a bench run on the PC, one process
    fcntl = None


def get_device_uuid(path):
    """Read the device UUID, minting one on first call.

    ONE UUID PER PHYSICAL PI, shared by every client on the box, so several
    sensors register on one Device row - which is what makes "this Pi lost
    power" a single fact rather than one per sensor. Which sensor is which is a
    separate question, answered by the UID in each sensor's own config file -
    see get_sensor_uid().

    Sharing needs no effort now: the Pi's directory is FLAT, so every client
    resolves this to the same device_uuid.txt by layout. It is minted on first
    call by whichever client starts first, and the rest read it.
    """
    path = Path(path)

    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(str(uuid.uuid4()))

    return path.read_text().strip()


# ===========================================================================
# SENSOR UID  (docs/plans/multiSensorPlan.md, Part A)
# ===========================================================================

UID_KEYS = ("UID", "uid", "Uid", "sensorUUID")


@contextmanager
def _locked(path):
    """Hold an exclusive lock on `path` (created if missing)."""
    with open(path, "a") as handle:
        if fcntl is not None:
            fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def get_sensor_uid(config_path, load):
    """The UID in a sensor's config file, making one and saving it if none.

    The UID is the sensor's identity: the backend answers the same sensorID for
    the same UID, whatever the location, the GPIO pin or the Pi. So the line has
    to stay in the file. Deleting it makes this a new sensor.

    `load` reads the file into a dict (pi_common.config.load_config_data).

    A UID that cannot be saved stops the script. Going on with an unsaved one
    would register another new sensor at every restart.
    """
    path = Path(config_path).resolve()

    uid = _read_uid(path, load)

    if uid is not None:
        return uid

    try:
        # Two scripts started on one config file must not each write a UID.
        with _locked(path.with_name(f".{path.name}.lock")):
            uid = _read_uid(path, load)

            if uid is None:
                uid = str(uuid.uuid4())
                _write_uid(path, uid)
                print(f"[config] new sensor UID {uid} saved in {path.name}")
    except OSError as e:
        raise SystemExit(
            f"[config] cannot save this sensor's UID in {path}: {e}. "
            f"The script needs to write to that file and its folder once."
        )

    return uid


def _read_uid(path, load):
    data = load(path)
    value = next((data[k] for k in UID_KEYS if data.get(k)), None)

    if value is None:
        return None

    try:
        return str(uuid.UUID(str(value)))
    except ValueError:
        raise SystemExit(
            f"[config] {path}: {value!r} is not a valid UID. Correct it, or "
            f"delete the line to register this as a new sensor."
        )


def _write_uid(path, uid):
    """Add the UID to a config file and leave everything else as it is.

    Written to a temporary file that then replaces the config, so a power cut
    leaves the old file or the new one, never half of one.
    """
    # newline="" keeps the file's own line endings.
    with open(path, "r", newline="") as file:
        text = file.read()

    try:
        data = json.loads(text)
    except ValueError:
        data = None

    if isinstance(data, dict):
        data = {k: v for k, v in data.items() if k not in UID_KEYS}
        data["UID"] = uid
        text = json.dumps(data, indent=2, ensure_ascii=False) + "\n"
    else:
        text = _with_uid_line(text, uid)

    tmp = path.with_name(f".{path.name}.tmp")

    with open(tmp, "w", newline="") as file:
        file.write(text)
        file.flush()
        os.fsync(file.fileno())

    shutil.copymode(path, tmp)
    os.replace(tmp, path)


def _with_uid_line(text, uid):
    eol = "\r\n" if "\r\n" in text else "\n"
    lines = text.splitlines(keepends=True)

    # An empty `UID:` line is filled in rather than joined by a second one.
    for i, line in enumerate(lines):
        key, separator, _ = line.partition(":")

        if separator and key.strip() in UID_KEYS:
            lines[i] = f"UID: {uid}{eol}"
            return "".join(lines)

    if text and not text.endswith(("\n", "\r")):
        text += eol

    return text + eol + eol.join([
        "# This sensor's identity, added by the script. Keep it: the same UID",
        "# keeps the same sensorID. Delete it when copying this file for an",
        "# extra sensor, and that one gets its own.",
        f"UID: {uid}",
    ]) + eol
