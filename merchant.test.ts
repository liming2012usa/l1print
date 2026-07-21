import test from 'node:test';
import assert from 'node:assert/strict';
import type { content_v2_1 } from 'googleapis';
import {
  priceToMicros,
  toProductInput,
  encodeProductInputName,
  runPool,
  toEnumValue,
} from './merchant.js';

test('priceToMicros converts to micros; handles empty/invalid', () => {
  assert.equal(priceToMicros('24.99'), '24990000');
  assert.equal(priceToMicros('0'), '0');
  assert.equal(priceToMicros('1'), '1000000');
  assert.equal(priceToMicros(undefined), undefined);
  assert.equal(priceToMicros(''), undefined);
  assert.equal(priceToMicros(null), undefined);
  assert.equal(priceToMicros('abc'), undefined);
});

test('encodeProductInputName matches Google unpadded base64url example', () => {
  // From the Merchant API docs: en~US~sku/123 -> ZW5-VVN-c2t1LzEyMw
  assert.equal(
    encodeProductInputName('accounts/123', 'en', 'US', 'sku/123'),
    'accounts/123/productInputs/ZW5-VVN-c2t1LzEyMw',
  );
});

test('encodeProductInputName is safe for offerIds containing spaces', () => {
  const name = encodeProductInputName('accounts/5', 'en', 'US', 'C1-navy-one size');
  assert.ok(name.startsWith('accounts/5/productInputs/'));
  const encoded = name.split('/').pop() as string;
  assert.ok(!/[/+=~ ]/.test(encoded), 'encoded segment is url-safe and unpadded');
  const decoded = Buffer.from(encoded, 'base64url').toString('utf8');
  assert.equal(decoded, 'en~US~C1-navy-one size');
});

test('toProductInput moves attributes under productAttributes and converts price', () => {
  const product: content_v2_1.Schema$Product = {
    offerId: 'C1-red-m',
    contentLanguage: 'en',
    targetCountry: 'US',
    channel: 'online',
    title: 'Tee - Red',
    description: 'A tee',
    link: 'https://l1print.com/p/1',
    imageLink: 'https://img/1.jpg',
    additionalImageLinks: ['https://img/2.jpg'],
    availability: 'in stock',
    condition: 'new',
    brand: 'ACME',
    mpn: 'C1',
    googleProductCategory: '212',
    productTypes: ['Apparel'],
    color: 'Red',
    sizes: ['M'],
    gender: 'male',
    ageGroup: 'adult',
    itemGroupId: 'C1',
    customLabel0: 'x',
    price: { value: '24.99', currency: 'USD' },
  };

  const input = toProductInput(product, 'US');

  assert.equal(input.offerId, 'C1-red-m');
  assert.equal(input.contentLanguage, 'en');
  assert.equal(input.feedLabel, 'US');
  // top-level channel/targetCountry are gone
  assert.equal((input as Record<string, unknown>).channel, undefined);
  assert.equal((input as Record<string, unknown>).targetCountry, undefined);

  const a = input.productAttributes!;
  assert.equal(a.title, 'Tee - Red');
  assert.equal(a.size, 'M'); // single value from sizes[0]
  assert.deepEqual(a.additionalImageLinks, ['https://img/2.jpg']);
  assert.deepEqual(a.price, { amountMicros: '24990000', currencyCode: 'USD' });
  assert.equal(a.googleProductCategory, '212');
  // enum attributes are normalized to Merchant API form
  assert.equal(a.availability, 'IN_STOCK');
  assert.equal(a.condition, 'NEW');
  assert.equal(a.gender, 'MALE');
  assert.equal(a.ageGroup, 'ADULT');
});

test('toEnumValue uppercases and underscores; empty -> undefined', () => {
  assert.equal(toEnumValue('in stock'), 'IN_STOCK');
  assert.equal(toEnumValue('New'), 'NEW');
  assert.equal(toEnumValue('  '), undefined);
  assert.equal(toEnumValue(undefined), undefined);
});

test('toProductInput omits price when absent', () => {
  const input = toProductInput({ offerId: 'A', contentLanguage: 'en' }, 'US');
  assert.equal(input.productAttributes?.price, undefined);
});

test('runPool processes all items, preserves order, caps concurrency', async () => {
  const items = Array.from({ length: 10 }, (_, i) => i);
  let inFlight = 0;
  let maxInFlight = 0;
  const results = await runPool(items, 3, async (n) => {
    inFlight += 1;
    maxInFlight = Math.max(maxInFlight, inFlight);
    await new Promise((r) => setTimeout(r, 5));
    inFlight -= 1;
    return n * 2;
  });
  assert.deepEqual(results, items.map((n) => n * 2)); // order preserved
  assert.ok(maxInFlight <= 3, `concurrency respected (was ${maxInFlight})`);
  assert.ok(maxInFlight >= 2, 'actually ran in parallel');
});

test('runPool handles empty input', async () => {
  assert.deepEqual(await runPool([], 5, async (x) => x), []);
});
