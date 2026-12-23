// Defer array elements so generated recursive Json fields remain readable.
type FrozenObject<T> = { readonly [K in keyof T]: Frozen<T[K]> };
export type Frozen<T> = T extends readonly (infer V)[]
  ? number extends T["length"]
    ? readonly Frozen<V>[]
    : FrozenObject<T>
  : FrozenObject<T>;
type Scalar = string | number | boolean | null;
type Fields<R, T> = {
  [K in keyof R]-?: Exclude<R[K], null | undefined> extends T ? K : never;
}[keyof R] &
  string;
export interface LocalQuery<R> {
  where?: Fields<R, Scalar> extends never ? never : Partial<Pick<R, Fields<R, Scalar>>>;
  search?: { field: Exclude<Fields<R, string>, Fields<R, null>>; text: string };
  orderBy?: Fields<R, Scalar>;
  direction?: "asc" | "desc";
  offset?: number;
  limit?: number;
}

function compare(a: Scalar | undefined, b: Scalar | undefined) {
  if (a === b) return 0;
  if (a === undefined) return -1;
  if (b === undefined) return 1;
  if (a === null) return -1;
  if (b === null) return 1;
  // Cross-type coercion can make comparisons non-transitive across pages.
  if (typeof a !== typeof b) return typeof a < typeof b ? -1 : 1;
  return a < b ? -1 : 1;
}

const utf8 = new TextEncoder();
const needsEncoding = /[^ -~]|["\\]/;
const field = (row: object, key: string) =>
  Object.hasOwn(row, key) ? (row as Record<string, Scalar>)[key] : undefined;

// The surrounding JSON quotes are identical for every key. Ordinary ASCII
// keys already have their canonical byte order and need no copy.
export function orderKey(key: string) {
  if (!needsEncoding.test(key)) return key;
  return String.fromCharCode(...utf8.encode(JSON.stringify(key).slice(1, -1)));
}

export function compareKeys(a: string, b: string) {
  return a.length - b.length || (a === b ? 0 : a < b ? -1 : 1);
}

type Entry<R> = readonly [string, Frozen<R>];
export function select<R extends object>(
  blocks: Iterable<ReadonlyMap<string, Entry<R>>>,
  count: number,
  query: LocalQuery<R> = {},
  ordered = false,
) {
  const { search, orderBy, direction, offset = 0, limit = Number.MAX_SAFE_INTEGER } = query;
  if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(limit) || limit < 1)
    throw new RangeError("Invalid local page");
  if (offset >= count) return [];
  // Uppercasing keeps substring matches independent of word boundaries (e.g. final sigma).
  const needle = search?.text.toUpperCase();
  const rankedSearch = search && Object.is(orderBy, search.field);
  const filters = Object.entries(query.where ?? {});

  const direct = ordered && orderBy === undefined;
  const page: Entry<R>[] = [];
  let skip = offset;
  const end = offset + limit;
  // Sort slot numbers so a full sort needs no object per candidate.
  // With filters the result size is unknown, so grow only as needed.
  const capacity = direct || search || filters.length ? 0 : Math.min(count, 2 * end);
  const entries = new Array<Entry<R>>(capacity);
  const ranks = new Array<Scalar | undefined>(capacity);
  const slots = new Array<number>(capacity);
  const bytes: string[] = [];
  const sign = direction === "desc" ? -1 : 1;
  const order = (a: number, b: number) =>
    sign * compare(ranks[a], ranks[b]) ||
    (ordered ? 0 : compareKeys(bytes[a] as string, bytes[b] as string));
  let used = 0;
  let worst: number | undefined;
  // The iterator crosses a block boundary once per range. Keep the hot
  // row loop on the map itself and skip whole blocks on unfiltered pages.
  scan: for (const block of blocks) {
    if (direct && !search && !filters.length && skip >= block.size) {
      skip -= block.size;
      continue;
    }
    candidates: for (const entry of block.values()) {
      const value = entry[1];
      for (let i = 0; i < filters.length; i++) {
        const [name, expected] = filters[i] as [string, unknown];
        if (!Object.is(field(value, name), expected)) continue candidates;
      }
      const rank = orderBy === undefined ? undefined : field(value, orderBy);
      // Apply cheap equality filters first, then discard rows that cannot
      // enter the page before doing a potentially expensive text search.
      const d = worst === undefined ? -1 : sign * compare(rank, ranks[worst]);
      if (d > 0 || (ordered && d === 0)) continue;
      if (search && needle !== undefined) {
        const text = rankedSearch ? rank : field(value, search.field);
        if (typeof text !== "string" || !text.toUpperCase().includes(needle)) continue;
      }
      if (direct) {
        if (skip > 0) skip--;
        else if (page.push(entry) === limit) break scan;
        continue;
      }
      // Reuse discarded slots without moving the retained entries or ranks.
      const slot = slots[used] ?? used;
      if (!ordered) {
        const encoded = orderKey(entry[0]);
        if (worst !== undefined && d === 0 && compareKeys(encoded, bytes[worst] as string) >= 0)
          continue;
        bytes[slot] = encoded;
      }
      slots[used++] = slot;
      entries[slot] = entry;
      ranks[slot] = rank;
      if (used === 2 * end) {
        slots.sort(order);
        used = end;
        worst = slots[end - 1];
        // Missing values sort first. In key order no later tie can win.
        if (ordered && sign > 0 && worst !== undefined && ranks[worst] === undefined) break scan;
      }
    }
  }
  if (direct) return page;
  if (used <= offset) return [];
  slots.length = used;
  slots.sort(order);
  return slots.slice(offset, end).map((slot) => entries[slot] as Entry<R>);
}
