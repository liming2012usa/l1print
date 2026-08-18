import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import os from 'node:os';
import { fileURLToPath } from 'node:url';
import { writeFile, mkdtemp } from 'node:fs/promises';
import Database from 'better-sqlite3';
import type { content_v2_1 } from 'googleapis';
import type { MerchantContext } from './merchant.js';
import {
  isNotFoundError,
  isForeignDataSourceError,
  isNetworkError,
  isRateLimitError,
  getRetryAfterMs,
  parseConcurrency,
  parseRefreshDays,
  parseConfirmDelaySeconds,
  shouldReuploadVariant,
  parseLimit,
  buildVariantOfferId,
  hashProduct,
  loadCachedVariants,
  upsertVariantRecord,
  upsertVariantRecords,
  uploadProducts,
  deleteStaleProducts,
  ensureAbsoluteUrl,
  slugify,
  applyTemplate,
  sanitizeDescription,
  buildTitleWithBrand,
  buildTitleWithColor,
  toArray,
  shouldExcludeSize,
  getEnvVar,
  resolvePath,
  parseCliArgs,
  getRetryDelayMs,
  withTimeout,
  describeVariant,
  printRunSummary,
  logApiError,
  logDuplicateOfferId,
  loadFeedProducts,
  loadMetaDataMaps,
  loadInlineCredentialsFromEnv,
  mapFeedProductToGoogleProduct,
} from './upload_to_gmc.js';
import type {
  MappingOptions,
  UploadQueueItem,
  CachedVariantRecord,
  SqliteDatabase,
  InferenceOptions,
} from './upload_to_gmc.js';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const FIXTURES = path.join(HERE, 'test_fixtures');
const FIXTURE_PRODUCTS = path.join(FIXTURES, 'products.sample.xml');
const FIXTURE_META = path.join(FIXTURES, 'meta_data.sample.xml');

function fullMapping(): MappingOptions {
  return {
    baseStoreUrl: 'https://l1print.com/',
    assetBaseUrl: 'https://assets.l1print.com/',
    productPathTemplate: '/blank_product/{id}/{nameSlug}',
    contentLanguage: 'en',
    targetCountry: 'US',
    channel: 'online',
    priceCurrency: 'USD',
    defaultAvailability: 'in stock',
    defaultCondition: 'new',
    defaultGpc: '212',
  };
}

// ---------- test helpers ----------

const MAPPING = { channel: 'online', contentLanguage: 'en', targetCountry: 'US' } as unknown as MappingOptions;

const notFound = () => ({ code: 404, errors: [{ reason: 'notFound', message: 'gone' }] });
const serverError = () => ({ code: 500, errors: [{ reason: 'internalError', message: 'boom' }] });
// Shape of a productInputs.delete against the wrong data source (item lives in
// another source, e.g. the legacy Content API feed mid-migration).
const foreignDataSourceError = () => ({
  code: 400,
  message: '[dataSource] The item does not belong to the given data source.',
  response: { data: { error: { details: [{ metadata: { REASON: 'INVALID_DATA_SOURCE_DOES_NOT_MATCH_ITEM' } }] } } },
});

// Builds a fake Merchant API context. `onInsert`/`onDelete` receive the offerId
// and may throw (a GMC-shaped error) to drive failure/notFound paths.
function makeCtx(opts: {
  onInsert?: (offerId: string) => void;
  onDelete?: (offerId: string) => void;
} = {}) {
  const inserted: string[] = [];
  const deleted: string[] = [];
  const decodeOfferId = (name: string): string => {
    const seg = name.split('/').pop() as string;
    return Buffer.from(seg, 'base64url').toString('utf8').split('~').slice(2).join('~');
  };
  const ctx = {
    account: 'accounts/1',
    dataSource: 'accounts/1/dataSources/9',
    feedLabel: 'US',
    products: {
      accounts: {
        productInputs: {
          insert: async ({ requestBody }: { requestBody: { offerId: string } }) => {
            opts.onInsert?.(requestBody.offerId);
            inserted.push(requestBody.offerId);
            return { data: { name: `accounts/1/productInputs/${requestBody.offerId}` } };
          },
          delete: async ({ name }: { name: string }) => {
            const offerId = decodeOfferId(name);
            opts.onDelete?.(offerId);
            deleted.push(offerId);
            return { data: {} };
          },
        },
      },
    },
  } as unknown as MerchantContext;
  return { ctx, inserted, deleted };
}

function makeDb(): SqliteDatabase {
  const db = new Database(':memory:');
  db.exec(`
    CREATE TABLE product_variants (
      offer_id TEXT PRIMARY KEY,
      item_group_id TEXT,
      hash TEXT NOT NULL,
      updated_at INTEGER NOT NULL
    )
  `);
  return db as unknown as SqliteDatabase;
}

function record(offerId: string, hash = 'h'): CachedVariantRecord {
  return { offerId, itemGroupId: 'g', hash, updatedAt: 1 };
}

async function quiet<T>(fn: () => Promise<T>): Promise<T> {
  const { log, error, warn } = console;
  console.log = console.error = console.warn = () => {};
  try {
    return await fn();
  } finally {
    Object.assign(console, { log, error, warn });
  }
}

// ---------- pure helpers ----------

test('isNotFoundError classifies GMC error shapes', () => {
  assert.equal(isNotFoundError({ errors: [{ reason: 'notFound' }] }), true);
  assert.equal(isNotFoundError({ code: 404, errors: [{ reason: 'notFound' }] }), true);
  assert.equal(isNotFoundError({ code: 404 }), true);
  assert.equal(isNotFoundError({ status: 404 }), true);
  assert.equal(isNotFoundError({ errors: [{ reason: 'internalError' }] }), false);
  assert.equal(isNotFoundError({ code: 500 }), false);
  assert.equal(isNotFoundError(null), false);
  assert.equal(isNotFoundError('notFound'), false);
});

test('isForeignDataSourceError classifies wrong-data-source deletes', () => {
  assert.equal(isForeignDataSourceError(foreignDataSourceError()), true);
  // Message fallback (no structured details).
  assert.equal(isForeignDataSourceError({ code: 400, message: 'The item does not belong to the given data source.' }), true);
  assert.equal(isForeignDataSourceError({ status: 400, message: 'does not belong to the given data source' }), true);
  // A 404 is notFound, not foreign.
  assert.equal(isForeignDataSourceError(notFound()), false);
  // A different 400 must not match.
  assert.equal(isForeignDataSourceError({ code: 400, message: 'invalid price' }), false);
  assert.equal(isForeignDataSourceError(null), false);
});

test('isNetworkError matches transient codes and messages only', () => {
  assert.equal(isNetworkError({ code: 'ETIMEDOUT' }), true);
  assert.equal(isNetworkError({ code: 'ECONNRESET' }), true);
  assert.equal(isNetworkError({ message: 'socket hang up' }), true);
  assert.equal(isNetworkError({ message: 'fetch failed' }), true);
  assert.equal(isNetworkError({ code: 'EPERM' }), false);
  assert.equal(isNetworkError({ message: 'bad request' }), false);
  assert.equal(isNetworkError({ errors: [{ reason: 'notFound' }] }), false);
  assert.equal(isNetworkError(undefined), false);
});

test('parseConcurrency parses, floors and caps; rejects junk', () => {
  assert.equal(parseConcurrency('20'), 20);
  assert.equal(parseConcurrency('999'), 50); // capped at MAX_CONCURRENCY
  assert.equal(parseConcurrency('3.9'), 3); // floored
  assert.equal(parseConcurrency('0'), undefined);
  assert.equal(parseConcurrency('abc'), undefined);
  assert.equal(parseConcurrency(undefined), undefined);
});

test('parseLimit accepts positive numbers only', () => {
  assert.equal(parseLimit('5'), 5);
  assert.equal(parseLimit('0'), undefined);
  assert.equal(parseLimit('x'), undefined);
});

test('buildVariantOfferId normalizes color but keeps raw lowercased size', () => {
  // Documents current behavior: color is slugified, size is only lowercased
  // (so "One Size" keeps its space). GMC stores this verbatim, verified live.
  assert.equal(buildVariantOfferId('C1', 'Navy Reflective', 'One Size'), 'C1-navy-reflective-one size');
  assert.equal(buildVariantOfferId('C1', 'Red', 'M'), 'C1-red-m');
  assert.equal(buildVariantOfferId('C1', undefined, undefined), 'C1-variant');
});

test('hashProduct is deterministic and sensitive to content', () => {
  const p = { offerId: 'A', title: 't', color: 'Red' } as content_v2_1.Schema$Product;
  assert.equal(hashProduct(p), hashProduct({ ...p }));
  assert.notEqual(hashProduct(p), hashProduct({ ...p, title: 't2' }));
});

// ---------- rate limiting ----------

test('isRateLimitError detects 429 and quota reasons', () => {
  assert.equal(isRateLimitError({ code: 429 }), true);
  assert.equal(isRateLimitError({ status: 429 }), true);
  assert.equal(isRateLimitError({ errors: [{ reason: 'rateLimitExceeded' }] }), true);
  assert.equal(isRateLimitError({ errors: [{ reason: 'userRateLimitExceeded' }] }), true);
  assert.equal(isRateLimitError({ errors: [{ reason: 'quotaExceeded' }] }), true);
  assert.equal(isRateLimitError({ code: 500 }), false);
  assert.equal(isRateLimitError({ errors: [{ reason: 'notFound' }] }), false);
  assert.equal(isRateLimitError(null), false);
});

test('getRetryAfterMs parses seconds and HTTP date; missing -> undefined', () => {
  assert.equal(getRetryAfterMs({ response: { headers: { 'retry-after': '2' } } }), 2000);
  assert.equal(getRetryAfterMs({ response: { headers: {} } }), undefined);
  assert.equal(getRetryAfterMs({}), undefined);
  const future = new Date(Date.now() + 3000).toUTCString();
  const ms = getRetryAfterMs({ response: { headers: { 'retry-after': future } } });
  assert.ok(ms !== undefined && ms > 500 && ms <= 3000);
});

test('uploadProducts retries a rate-limited item, then succeeds', async () => {
  const db = makeDb();
  let calls = 0;
  const { ctx } = makeCtx({
    onInsert: (offerId) => {
      if (offerId === 'A') {
        calls += 1;
        if (calls === 1) throw { code: 429, response: { headers: { 'retry-after': '0' } } };
      }
    },
  });
  const items: UploadQueueItem[] = [{ product: { offerId: 'A' }, hash: 'h1' }];

  const report = await quiet(() => uploadProducts(items, ctx, db, false, 1));

  assert.deepEqual(report, { planned: 1, success: 1, failed: 0 });
  assert.equal(calls, 2); // retried once after the 429
  assert.equal(loadCachedVariants(db).has('A'), true);
  db.close();
});

// ---------- uploadProducts (Merchant API + pool) ----------

test('uploadProducts inserts each item and records every success', async () => {
  const db = makeDb();
  const { ctx, inserted } = makeCtx();
  const items: UploadQueueItem[] = [
    { product: { offerId: 'A', title: 'a' }, hash: 'h1' },
    { product: { offerId: 'B', title: 'b' }, hash: 'h2' },
    { product: { offerId: 'C', title: 'c' }, hash: 'h3' },
  ];

  await quiet(() => uploadProducts(items, ctx, db, false, 2));

  assert.deepEqual(inserted.sort(), ['A', 'B', 'C']);
  const cached = loadCachedVariants(db);
  assert.equal(cached.size, 3);
  assert.equal(cached.get('A')?.hash, 'h1');
  db.close();
});

test('uploadProducts records only successful items, not failed ones', async () => {
  const db = makeDb();
  const { ctx } = makeCtx({
    onInsert: (offerId) => {
      if (offerId === 'B') throw serverError();
    },
  });
  const items: UploadQueueItem[] = [
    { product: { offerId: 'A' }, hash: 'h1' },
    { product: { offerId: 'B' }, hash: 'h2' },
    { product: { offerId: 'C' }, hash: 'h3' },
  ];

  await quiet(() => uploadProducts(items, ctx, db, false, 5));

  const cached = loadCachedVariants(db);
  assert.deepEqual([...cached.keys()].sort(), ['A', 'C']);
  db.close();
});

test('uploadProducts dry-run makes no API calls and writes nothing', async () => {
  const db = makeDb();
  const { ctx, inserted } = makeCtx();
  const items: UploadQueueItem[] = [{ product: { offerId: 'A' }, hash: 'h1' }];

  await quiet(() => uploadProducts(items, ctx, db, true, 5));

  assert.equal(inserted.length, 0);
  assert.equal(loadCachedVariants(db).size, 0);
  db.close();
});

// ---------- deleteStaleProducts (Merchant API + pool) ----------

test('deleteStaleProducts purges success, notFound and foreign source, keeps real errors', async () => {
  const db = makeDb();
  upsertVariantRecords(db, [record('A'), record('B'), record('C'), record('D')]);

  const { ctx } = makeCtx({
    onDelete: (offerId) => {
      if (offerId === 'B') throw notFound(); // already gone
      if (offerId === 'C') throw serverError(); // real error -> keep
      if (offerId === 'D') throw foreignDataSourceError(); // lives in another source
    },
  });

  await quiet(() => deleteStaleProducts(['A', 'B', 'C', 'D'], ctx, 'en', db, false, 10));

  const cached = loadCachedVariants(db);
  assert.equal(cached.has('A'), false); // deleted -> purged
  assert.equal(cached.has('B'), false); // notFound -> purged (stops the loop)
  assert.equal(cached.has('C'), true); // error -> retained for next run
  assert.equal(cached.has('D'), false); // foreign source -> purged (stops the loop)
  db.close();
});

test('deleteStaleProducts dry-run makes no API calls and purges nothing', async () => {
  const db = makeDb();
  upsertVariantRecords(db, [record('A')]);
  const { ctx, deleted } = makeCtx();

  await quiet(() => deleteStaleProducts(['A'], ctx, 'en', db, true, 10));

  assert.equal(deleted.length, 0);
  assert.equal(loadCachedVariants(db).has('A'), true);
  db.close();
});

// ---------- pure string/url/title helpers ----------

test('slugify normalizes to lowercase kebab and strips punctuation', () => {
  assert.equal(slugify('Hello World!'), 'hello-world');
  assert.equal(slugify("Port Authority Women's Polo"), 'port-authority-womens-polo');
  assert.equal(slugify('  multiple   spaces_and-dashes '), 'multiple-spaces-and-dashes');
  assert.equal(slugify(undefined), '');
  assert.equal(slugify(''), '');
});

test('ensureAbsoluteUrl joins relative paths and passes through absolute', () => {
  assert.equal(ensureAbsoluteUrl('https://x.com/', '/a/b.png'), 'https://x.com/a/b.png');
  assert.equal(ensureAbsoluteUrl('https://x.com', 'a/b.png'), 'https://x.com/a/b.png');
  assert.equal(ensureAbsoluteUrl('https://x.com/', 'https://cdn.com/c.png'), 'https://cdn.com/c.png');
  assert.equal(ensureAbsoluteUrl('https://x.com/', undefined), undefined);
});

test('applyTemplate substitutes id/code/nameSlug', () => {
  const out = applyTemplate('/p/{id}/{code}/{nameSlug}', { id: '1', code: 'C9', name: 'Red Shirt' });
  assert.equal(out, '/p/1/C9/red-shirt');
});

test('sanitizeDescription decodes entities, converts markup, drops tags', () => {
  const out = sanitizeDescription('<p>Hello&amp;Co</p><ul><li>One</li><li>Two</li></ul>');
  assert.ok(out.includes('Hello&Co'));
  assert.ok(out.includes('• One'));
  assert.ok(out.includes('• Two'));
  assert.ok(!out.includes('<'));
  assert.equal(sanitizeDescription(undefined), '');
});

test('buildTitleWithBrand prepends brand unless already present', () => {
  assert.equal(buildTitleWithBrand('Polo', 'Nike'), 'Nike Polo');
  assert.equal(buildTitleWithBrand('Nike Polo', 'Nike'), 'Nike Polo');
  assert.equal(buildTitleWithBrand('Polo', undefined), 'Polo');
  assert.equal(buildTitleWithBrand('Polo', '   '), 'Polo');
});

test('buildTitleWithColor appends a single color and "& More Colors" for many', () => {
  const single = buildTitleWithColor('Tee', 'Red', [{ clr: { name: 'Red' } }]);
  assert.equal(single, 'Tee - Red');
  const many = buildTitleWithColor('Tee', undefined, [{ clr: { name: 'Red' } }, { clr: { name: 'Blue' } }]);
  assert.ok(many.includes('& More Colors'));
  assert.equal(buildTitleWithColor('', 'Red', []), '');
  // overlong base falls back to "Multiple Colors" truncation path
  const longBase = 'X'.repeat(200);
  const fallback = buildTitleWithColor(longBase, undefined, [{ clr: { name: 'Red' } }, { clr: { name: 'Blue' } }]);
  assert.ok(fallback.length <= 150);
});

test('toArray normalizes scalar/array/undefined', () => {
  assert.deepEqual(toArray(undefined), []);
  assert.deepEqual(toArray('x'), ['x']);
  assert.deepEqual(toArray(['x', 'y']), ['x', 'y']);
});

test('shouldExcludeSize matches only the oversized tokens', () => {
  assert.equal(shouldExcludeSize('3XL'), true);
  assert.equal(shouldExcludeSize('4xl'), true);
  assert.equal(shouldExcludeSize(' 6XL '), true);
  assert.equal(shouldExcludeSize('M'), false);
  assert.equal(shouldExcludeSize('2XL'), false);
  assert.equal(shouldExcludeSize(''), false);
});

test('describeVariant collapses whitespace and labels attributes', () => {
  const { displayTitle, variantLabel } = describeVariant({ title: '  A   B ', color: 'Red', sizes: ['M'] });
  assert.equal(displayTitle, 'A B');
  assert.ok(variantLabel.includes('color: Red'));
  assert.ok(variantLabel.includes('size: M'));
  const fallback = describeVariant({});
  assert.ok(fallback.displayTitle === 'n/a');
});

// ---------- env / cli / path helpers ----------

test('getEnvVar returns value, fallback, or throws', () => {
  process.env.__TEST_VAR__ = '  hello  ';
  assert.equal(getEnvVar('__TEST_VAR__'), 'hello');
  delete process.env.__TEST_VAR__;
  assert.equal(getEnvVar('__TEST_VAR__', 'fb'), 'fb');
  assert.throws(() => getEnvVar('__TEST_VAR__'));
});

test('resolvePath handles absolute, relative and default', () => {
  assert.equal(resolvePath('/abs/x.xml'), '/abs/x.xml');
  assert.equal(resolvePath('rel.xml'), path.resolve(process.cwd(), 'rel.xml'));
  assert.ok(path.isAbsolute(resolvePath(undefined)));
});

test('parseCliArgs parses all flags (space and = forms)', () => {
  const a = parseCliArgs(['--xml', '/x.xml', '--meta', '/m.xml', '--dry-run', '--limit', '50', '--concurrency', '30', '--data-source', 'accounts/1/dataSources/9', '--feed-label', 'CA', '--infer-description']);
  assert.equal(a.xmlPath, '/x.xml');
  assert.equal(a.metaPath, '/m.xml');
  assert.equal(a.dryRun, true);
  assert.equal(a.limit, 50);
  assert.equal(a.concurrency, 30);
  assert.equal(a.dataSource, 'accounts/1/dataSources/9');
  assert.equal(a.feedLabel, 'CA');
  assert.equal(a.includeDescriptionInInference, true);

  const b = parseCliArgs(['--xml=/y.xml', '--meta=/n.xml', '--limit=10', '--concurrency=15', '--no-infer-description']);
  assert.equal(b.xmlPath, '/y.xml');
  assert.equal(b.limit, 10);
  assert.equal(b.concurrency, 15);
  assert.equal(b.includeDescriptionInInference, false);

  const c = parseCliArgs([]);
  assert.equal(c.dryRun, false);
  assert.equal(c.concurrency, 20); // default
  assert.equal(c.feedLabel, 'US'); // default
});

test('getRetryDelayMs grows exponentially and caps', () => {
  assert.equal(getRetryDelayMs(0), 10_000);
  assert.equal(getRetryDelayMs(1), 20_000);
  assert.equal(getRetryDelayMs(2), 40_000);
  assert.equal(getRetryDelayMs(50), 120_000); // capped at RETRY_MAX_DELAY_MS
});

test('withTimeout resolves fast promises and rejects slow ones', async () => {
  assert.equal(await withTimeout(Promise.resolve(42), 1000, 'fast'), 42);
  await assert.rejects(
    () => withTimeout(new Promise(() => {}), 5, 'slow'),
    /timed out/,
  );
});

// ---------- logging helpers (coverage: must not throw) ----------

test('logApiError handles structured, Error and primitive inputs', async () => {
  await quiet(async () => {
    logApiError('ctx', { errors: [{ reason: 'notFound', message: 'gone' }] });
    logApiError('ctx', new Error('boom'));
    logApiError('ctx', 'weird');
  });
  assert.ok(true);
});

test('logDuplicateOfferId formats a line', async () => {
  await quiet(async () => {
    logDuplicateOfferId({ offerId: 'A', itemGroupId: 'g', color: 'Red', sizes: ['M'], title: 'T' });
  });
  assert.ok(true);
});

// ---------- credentials ----------

test('loadInlineCredentialsFromEnv: unset, inline JSON, file path, invalid', async () => {
  const original = process.env.GOOGLE_SERVICE_ACCOUNT_JSON;
  try {
    delete process.env.GOOGLE_SERVICE_ACCOUNT_JSON;
    assert.equal(await loadInlineCredentialsFromEnv(), undefined);

    process.env.GOOGLE_SERVICE_ACCOUNT_JSON = '{"client_email":"svc@x.iam"}';
    assert.deepEqual(await loadInlineCredentialsFromEnv(), { client_email: 'svc@x.iam' });

    const dir = await mkdtemp(path.join(os.tmpdir(), 'gmc-cred-'));
    const file = path.join(dir, 'key.json');
    await writeFile(file, '{"client_email":"file@x.iam"}');
    process.env.GOOGLE_SERVICE_ACCOUNT_JSON = file;
    assert.deepEqual(await loadInlineCredentialsFromEnv(), { client_email: 'file@x.iam' });

    process.env.GOOGLE_SERVICE_ACCOUNT_JSON = '{not valid';
    assert.equal(await quiet(() => loadInlineCredentialsFromEnv()), undefined);
  } finally {
    if (original === undefined) delete process.env.GOOGLE_SERVICE_ACCOUNT_JSON;
    else process.env.GOOGLE_SERVICE_ACCOUNT_JSON = original;
  }
});

// ---------- feed / metadata loading ----------

test('loadMetaDataMaps parses categories and manufacturers; bad path -> empty', async () => {
  const meta = await loadMetaDataMaps(FIXTURE_META);
  assert.ok(Object.keys(meta.categories).length > 0);
  assert.ok(Object.keys(meta.manufacturers).length > 0);

  const empty = await quiet(() => loadMetaDataMaps('/no/such/file.xml'));
  assert.deepEqual(empty, { categories: {}, manufacturers: {} });
});

test('loadFeedProducts reads products; empty doc -> []', async () => {
  const products = await loadFeedProducts(FIXTURE_PRODUCTS);
  assert.ok(products.length >= 5);

  const dir = await mkdtemp(path.join(os.tmpdir(), 'gmc-feed-'));
  const empty = path.join(dir, 'empty.xml');
  await writeFile(empty, '<?xml version="1.0"?><products></products>');
  assert.deepEqual(await loadFeedProducts(empty), []);
});

// ---------- full mapping pipeline (covers color/image/inference helpers) ----------

test('mapFeedProductToGoogleProduct produces valid variants across fixture catalog', async () => {
  const meta = await loadMetaDataMaps(FIXTURE_META);
  const products = await loadFeedProducts(FIXTURE_PRODUCTS);
  const mapping = fullMapping();
  const inference: InferenceOptions = { includeDescription: false };

  let totalVariants = 0;
  const offerIds = new Set<string>();
  for (const product of products) {
    const variants = mapFeedProductToGoogleProduct(product, mapping, meta.categories, meta.manufacturers, inference);
    assert.ok(variants.length > 0, 'each product yields at least one variant');
    for (const v of variants) {
      assert.ok(v.offerId, 'offerId set');
      assert.ok(v.title && v.title.length > 0 && v.title.length <= 150, 'title within GMC limit');
      assert.ok(['male', 'female', 'unisex'].includes(String(v.gender)));
      assert.ok(['newborn', 'infant', 'toddler', 'kids', 'adult'].includes(String(v.ageGroup)));
      assert.equal(v.channel, 'online');
      assert.equal(v.contentLanguage, 'en');
      assert.equal(v.targetCountry, 'US');
      assert.ok(v.link?.startsWith('https://l1print.com/'));
      offerIds.add(String(v.offerId));
    }
    totalVariants += variants.length;
  }
  assert.ok(totalVariants > products.length, 'variants expand beyond raw products');
  assert.ok(offerIds.size > 0);
});

test('mapFeedProductToGoogleProduct with includeDescription inference still maps', async () => {
  const meta = await loadMetaDataMaps(FIXTURE_META);
  const products = await loadFeedProducts(FIXTURE_PRODUCTS);
  const variants = mapFeedProductToGoogleProduct(
    products[0],
    fullMapping(),
    meta.categories,
    meta.manufacturers,
    { includeDescription: true },
  );
  assert.ok(variants.length > 0);
  assert.ok(variants.every((v) => v.offerId));
});

test('mapFeedProductToGoogleProduct handles a minimal product with no colors/sizes', () => {
  const variants = mapFeedProductToGoogleProduct(
    { id: '9', code: 'Z9', name: 'Bare Item', price: '5' },
    fullMapping(),
    {},
    {},
    { includeDescription: false },
  );
  assert.equal(variants.length, 1);
  assert.equal(variants[0].offerId, 'Z9-9-variant');
  assert.equal(variants[0].price?.value, '5.00');
});

// ---------- single-record upsert ----------

test('upsertVariantRecord inserts then updates on conflict', () => {
  const db = makeDb();
  upsertVariantRecord(db, record('A', 'h1'));
  assert.equal(loadCachedVariants(db).get('A')?.hash, 'h1');
  upsertVariantRecord(db, record('A', 'h2'));
  assert.equal(loadCachedVariants(db).get('A')?.hash, 'h2');
  assert.equal(loadCachedVariants(db).size, 1);
  db.close();
});

// ---------- 30-day expiry refresh ----------

test('parseRefreshDays accepts 1..29 days only', () => {
  assert.equal(parseRefreshDays('25'), 25);
  assert.equal(parseRefreshDays('1'), 1);
  assert.equal(parseRefreshDays('30'), undefined); // must stay under 30
  assert.equal(parseRefreshDays('0'), undefined);
  assert.equal(parseRefreshDays('abc'), undefined);
  assert.equal(parseRefreshDays(undefined), undefined);
});

test('shouldReuploadVariant: new, changed, aged, and fresh', () => {
  const DAY = 24 * 60 * 60 * 1000;
  const maxAge = 25 * DAY;
  const now = 1_000_000_000_000;

  // new (no cache) -> upload
  assert.equal(shouldReuploadVariant(undefined, 'h', maxAge, now), true);
  // changed hash -> upload
  assert.equal(shouldReuploadVariant({ offerId: 'A', hash: 'old', updatedAt: now }, 'new', maxAge, now), true);
  // unchanged + fresh (uploaded 10 days ago) -> skip
  assert.equal(shouldReuploadVariant({ offerId: 'A', hash: 'h', updatedAt: now - 10 * DAY }, 'h', maxAge, now), false);
  // unchanged + aged (26 days) -> refresh to beat GMC expiry
  assert.equal(shouldReuploadVariant({ offerId: 'A', hash: 'h', updatedAt: now - 26 * DAY }, 'h', maxAge, now), true);
  // exactly at threshold -> refresh
  assert.equal(shouldReuploadVariant({ offerId: 'A', hash: 'h', updatedAt: now - 25 * DAY }, 'h', maxAge, now), true);
});

test('parseCliArgs parses --refresh-days into refreshMaxAgeMs; default 25', () => {
  const DAY = 24 * 60 * 60 * 1000;
  assert.equal(parseCliArgs([]).refreshMaxAgeMs, 25 * DAY);
  assert.equal(parseCliArgs(['--refresh-days', '10']).refreshMaxAgeMs, 10 * DAY);
  assert.equal(parseCliArgs(['--refresh-days=7']).refreshMaxAgeMs, 7 * DAY);
  assert.equal(parseCliArgs(['--refresh-days', '99']).refreshMaxAgeMs, 25 * DAY); // invalid -> default
});

// ---------- run summary ----------

function capture(fn: () => void): string {
  const { log } = console;
  const out: string[] = [];
  console.log = (...args: unknown[]) => { out.push(args.map(String).join(' ')); };
  try { fn(); } finally { console.log = log; }
  return out.join('\n');
}

test('printRunSummary shows planned and actual counts', () => {
  const out = capture(() => printRunSummary(
    { planned: 12, success: 11, failed: 1 },
    { planned: 5, deleted: 2, alreadyGone: 2, foreignSource: 1, failed: 0 },
    false,
    false,
  ));
  assert.ok(out.includes('RUN SUMMARY'));
  assert.ok(out.includes('12 planned'));
  assert.ok(out.includes('11 succeeded, 1 failed'));
  assert.ok(out.includes('5 planned'));
  assert.ok(out.includes('2 deleted, 2 already-gone, 1 in other source, 0 failed'));
});

test('printRunSummary handles dry-run, skipped deletes, and empty state', () => {
  const dry = capture(() => printRunSummary(
    { planned: 3, success: 0, failed: 0 },
    { planned: 4, deleted: 0, alreadyGone: 0, foreignSource: 0, failed: 0 },
    false,
    true,
  ));
  assert.ok(dry.includes('dry-run'));
  assert.ok(dry.includes('3 would be created/updated'));
  assert.ok(dry.includes('4 would be deleted'));

  const skipped = capture(() => printRunSummary({ planned: 0, success: 0, failed: 0 }, undefined, true, false));
  assert.ok(skipped.includes('Uploads:  none needed'));
  assert.ok(skipped.includes('Deletes:  skipped'));

  const none = capture(() => printRunSummary(undefined, undefined, false, false));
  assert.ok(none.includes('Uploads:  none needed'));
  assert.ok(none.includes('Deletes:  none needed'));
});

test('uploadProducts returns a report with planned/success/failed', async () => {
  const db = makeDb();
  const { ctx } = makeCtx({
    onInsert: (offerId) => {
      if (offerId === 'B') throw serverError();
    },
  });
  const items: UploadQueueItem[] = [
    { product: { offerId: 'A' }, hash: 'h1' },
    { product: { offerId: 'B' }, hash: 'h2' },
  ];
  const report = await quiet(() => uploadProducts(items, ctx, db, false, 5));
  assert.deepEqual(report, { planned: 2, success: 1, failed: 1 });
  db.close();
});

test('deleteStaleProducts returns a report with deleted/alreadyGone/foreignSource/failed', async () => {
  const db = makeDb();
  upsertVariantRecords(db, [record('A'), record('B'), record('C'), record('D')]);
  const { ctx } = makeCtx({
    onDelete: (offerId) => {
      if (offerId === 'B') throw notFound();
      if (offerId === 'C') throw serverError();
      if (offerId === 'D') throw foreignDataSourceError();
    },
  });
  const report = await quiet(() => deleteStaleProducts(['A', 'B', 'C', 'D'], ctx, 'en', db, false, 10));
  assert.deepEqual(report, { planned: 4, deleted: 1, alreadyGone: 1, foreignSource: 1, failed: 1 });
  db.close();
});

// ---------- confirm delay (pre-mutation countdown) ----------

test('parseConfirmDelaySeconds allows 0 and caps; rejects negatives/junk', () => {
  assert.equal(parseConfirmDelaySeconds('10'), 10);
  assert.equal(parseConfirmDelaySeconds('0'), 0); // 0 = no wait
  assert.equal(parseConfirmDelaySeconds('999'), 120); // capped
  assert.equal(parseConfirmDelaySeconds('-5'), undefined);
  assert.equal(parseConfirmDelaySeconds('abc'), undefined);
  assert.equal(parseConfirmDelaySeconds(''), undefined);
  assert.equal(parseConfirmDelaySeconds(undefined), undefined);
});

test('parseCliArgs: confirm delay defaults to 10s; flags/--yes override', () => {
  assert.equal(parseCliArgs([]).confirmDelayMs, 10_000); // default
  assert.equal(parseCliArgs(['--confirm-delay', '3']).confirmDelayMs, 3_000);
  assert.equal(parseCliArgs(['--confirm-delay=0']).confirmDelayMs, 0);
  assert.equal(parseCliArgs(['--yes']).confirmDelayMs, 0);
  assert.equal(parseCliArgs(['--no-wait']).confirmDelayMs, 0);
});
