import unittest

from main import (
    convertFromFormat1,
    convertFromFormat2,
    jsonData1,
    jsonData2,
    jsonExpectedResult,
    main,
)


class TelemetryNormalizationTests(unittest.TestCase):
    def test_format_1_matches_expected_schema(self):
        self.assertEqual(convertFromFormat1(jsonData1), jsonExpectedResult)

    def test_format_2_utc_timestamp_matches_expected_schema(self):
        self.assertEqual(convertFromFormat2(jsonData2), jsonExpectedResult)

    def test_format_2_supports_z_and_explicit_offset_timestamps(self):
        with_offset = {
            **jsonData2,
            "timestamp": "2021-06-23T16:27:17.783+05:30",
        }
        result = convertFromFormat2(with_offset)
        self.assertEqual(result["timestamp"], jsonExpectedResult["timestamp"])

    def test_main_handles_list_of_mixed_formats(self):
        results = main([jsonData1, jsonData2])
        self.assertEqual(results, [jsonExpectedResult, jsonExpectedResult])

    def test_invalid_format_1_location_raises_value_error(self):
        bad_payload = {**jsonData1, "location": "japan/tokyo"}
        with self.assertRaises(ValueError):
            convertFromFormat1(bad_payload)

    def test_invalid_format_2_timestamp_raises_value_error(self):
        bad_payload = {**jsonData2, "timestamp": ""}
        with self.assertRaises(ValueError):
            convertFromFormat2(bad_payload)

    def test_non_dict_payload_raises_type_error(self):
        with self.assertRaises(TypeError):
            main("not-a-dict")


if __name__ == "__main__":
    unittest.main()
