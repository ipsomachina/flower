import assert from "node:assert/strict";
import test from "node:test";
import {
  canAdmit,
  captureAdmission,
  prepareErasure,
  stillCoordinated,
} from "../dist/offline-admission.js";
import { markRevocation } from "../dist/offline-invalidation.js";

test("an uncoordinated invalidation remains a boundary after an unrelated coordinated erase", async (t) => {
  const values = new Map();
  t.after(() => {
    delete globalThis.window;
  });
  let quota = Infinity;
  globalThis.window = {
    localStorage: {
      getItem: (key) => values.get(key) ?? null,
      setItem(key, value) {
        if (value.length > quota) throw new DOMException("storage full", "QuotaExceededError");
        values.set(key, value);
      },
      removeItem: (key) => values.delete(key),
    },
  };
  const pending = captureAdmission();
  // An erase without a lock replaces the origin stamp without writing admission history.
  markRevocation();
  assert.equal(stillCoordinated(pending), false);
  (await prepareErasure("other", undefined, true))(true);
  assert.equal(await canAdmit(pending, "mine", "route"), false);
  assert.equal(stillCoordinated(pending), false);
  const fresh = captureAdmission();
  (await prepareErasure("other", "private-view", true))(true);
  assert.equal(await canAdmit(fresh, "mine", "route"), true);
  assert.equal(await canAdmit(fresh, "other", "private-view"), false);
  assert.doesNotMatch(JSON.stringify([...values.values()]), /other|private-view/);
  quota = 64;
  const receipt = (await prepareErasure("mine", undefined, true))(true);
  assert.equal(
    typeof receipt,
    "string",
    "The compact fallback fits after the history exceeds quota",
  );
  assert.equal(stillCoordinated(fresh), false);
});
