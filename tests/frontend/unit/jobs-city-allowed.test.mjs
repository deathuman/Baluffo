import test from "node:test";
import assert from "node:assert/strict";
import {
  isSemanticallyValidLocationValue,
  sanitizeLocationField
} from "../../../frontend/jobs/domain/query.js";

test("city filter allowed tokens stay valid city values", () => {
  for (const value of ["Singapore", "McLean", "Newport News", "Brighton and Hove"]) {
    assert.equal(isSemanticallyValidLocationValue(value, "city"), true, value);
    assert.equal(sanitizeLocationField(value, "city"), value, value);
  }
  assert.equal(isSemanticallyValidLocationValue("Japan", "city"), false);
  assert.equal(sanitizeLocationField("Japan", "city"), "");
});
