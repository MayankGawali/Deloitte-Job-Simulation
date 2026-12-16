import datetime
import json
from pathlib import Path
import unittest

BASE_DIR = Path(__file__).resolve().parent
ISO_FORMAT = '%Y-%m-%dT%H:%M:%S.%fZ'

with (BASE_DIR / "data-1.json").open("r", encoding='utf-8') as f:
    jsonData1 = json.load(f)
with (BASE_DIR / "data-2.json").open("r", encoding='utf-8') as f:
    jsonData2 = json.load(f)
with (BASE_DIR / "data-result.json").open("r", encoding='utf-8') as f:
    jsonExpectedResult = json.load(f)


def _parse_iso_utc_ms(timestamp_str):
    if not isinstance(timestamp_str, str) or not timestamp_str.strip():
        raise ValueError("Timestamp must be a non-empty ISO-8601 string")
    normalized = timestamp_str.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt_obj = datetime.datetime.fromisoformat(normalized)
    if dt_obj.tzinfo is None:
        dt_obj = dt_obj.replace(tzinfo=datetime.timezone.utc)
    else:
        dt_obj = dt_obj.astimezone(datetime.timezone.utc)
    return round(dt_obj.timestamp() * 1000)


def convertFromFormat1(jsonObject):
    if not isinstance(jsonObject, dict):
        raise TypeError("Format 1 payload must be a JSON object")

    location_parts = (jsonObject.get('location') or '').split('/')
    if len(location_parts) != 5 or any(not part for part in location_parts):
        raise ValueError(
            "Format 1 'location' must contain 5 slash-separated segments: "
            "country/city/area/factory/section"
        )

    return {
        'deviceID': jsonObject['deviceID'],
        'deviceType': jsonObject['deviceType'],
        'timestamp': jsonObject['timestamp'],
        'location': {
            'country': location_parts[0],
            'city': location_parts[1],
            'area': location_parts[2],
            'factory': location_parts[3],
            'section': location_parts[4],
        },
        'data': {
            'status': jsonObject['operationStatus'],
            'temperature': jsonObject['temp'],
        },
    }


def convertFromFormat2(jsonObject):
    if not isinstance(jsonObject, dict):
        raise TypeError("Format 2 payload must be a JSON object")

    device = jsonObject.get('device')
    data = jsonObject.get('data')
    if not isinstance(device, dict) or not isinstance(data, dict):
        raise ValueError("Format 2 payload must contain 'device' and 'data' objects")

    timestamp_ms = _parse_iso_utc_ms(jsonObject.get('timestamp'))

    return {
        'deviceID': device['id'],
        'deviceType': device['type'],
        'timestamp': timestamp_ms,
        'location': {
            'country': jsonObject['country'],
            'city': jsonObject['city'],
            'area': jsonObject['area'],
            'factory': jsonObject['factory'],
            'section': jsonObject['section'],
        },
        'data': {
            'status': data['status'],
            'temperature': data['temperature'],
        },
    }


def main(jsonObject):
    if isinstance(jsonObject, list):
        return [main(item) for item in jsonObject]
    if not isinstance(jsonObject, dict):
        raise TypeError("Input payload must be a telemetry object or list of objects")

    if jsonObject.get('data') is None:
        return convertFromFormat1(jsonObject)
    return convertFromFormat2(jsonObject)


class TestSolution(unittest.TestCase):
    def test_sanity(self):
        result = json.loads(json.dumps(jsonExpectedResult))
        self.assertEqual(result, jsonExpectedResult)

    def test_dataType1(self):
        result = main(jsonData1)
        self.assertEqual(result, jsonExpectedResult, 'Converting from Type 1 failed')

    def test_dataType2(self):
        result = main(jsonData2)
        self.assertEqual(result, jsonExpectedResult, 'Converting from Type 2 failed')


if __name__ == '__main__':
    unittest.main(argv=['first-arg-is-ignored'])
