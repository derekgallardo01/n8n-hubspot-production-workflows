#!/usr/bin/env node
/**
 * Strict Node.js execution harness matching real n8n v1.x Code node & expression semantics.
 *
 * Enforces real n8n runtime contracts so workflows verified here execute cleanly in real n8n:
 * - Async Code nodes with `this.helpers.getBinaryDataBuffer(itemIndex, propertyName)`
 * - Strict `runOnceForEachItem` (throws if an Array is returned, matching real n8n)
 * - Strict `$('Node Name')` (throws if node hasn't executed; exposes `.isExecuted`)
 * - Paired-item lineage resolution (`_lineage[nodeName]`) across IF/Switch branches
 * - `$binary` and `$input.first().binary` exposure for Webhook `rawBody: true`
 */
'use strict';

const fs = require('fs');
const crypto = require('crypto');

const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;

function makeNodeAccessor(nodeOutputs, itemIndex = 0, lineage = null) {
  return function $(nodeName) {
    const executed = Object.prototype.hasOwnProperty.call(nodeOutputs, nodeName);
    const items = executed ? nodeOutputs[nodeName] : [];

    function requireExecuted() {
      if (!executed) {
        throw new Error(`Node '${nodeName}' hasn't been executed`);
      }
    }

    function resolvePairedItem() {
      requireExecuted();
      if (lineage && Object.prototype.hasOwnProperty.call(lineage, nodeName)) {
        const mappedIdx = lineage[nodeName];
        if (items[mappedIdx] !== undefined) {
          return items[mappedIdx];
        }
      }
      if (items[itemIndex] !== undefined) {
        return items[itemIndex];
      }
      return items[0] || { json: {} };
    }

    return {
      isExecuted: executed,
      all: () => {
        requireExecuted();
        return items;
      },
      first: () => {
        requireExecuted();
        return items.length > 0 ? items[0] : { json: {} };
      },
      last: () => {
        requireExecuted();
        return items.length > 0 ? items[items.length - 1] : { json: {} };
      },
      get item() {
        return resolvePairedItem();
      },
    };
  };
}

function makeHelpers(items) {
  return {
    async getBinaryDataBuffer(itemIndex, propertyName) {
      const target = items[itemIndex];
      if (!target || !target.binary || !target.binary[propertyName]) {
        throw new Error(
          `Binary property '${propertyName}' does not exist on item ${itemIndex}`
        );
      }
      const b = target.binary[propertyName];
      if (typeof b.data === 'string') {
        return Buffer.from(b.data, 'base64');
      }
      throw new Error(`Binary property '${propertyName}' has invalid data payload`);
    },
  };
}

function evalExpression(expr, ctx) {
  const { itemJson, itemBinary, items, nodeOutputs, env, itemIndex = 0, lineage = null } = ctx;
  const $ = makeNodeAccessor(nodeOutputs, itemIndex, lineage);
  const currentItem = items[itemIndex] || { json: itemJson, binary: itemBinary || {} };
  const $input = {
    all: () => items,
    first: () => (items.length > 0 ? items[0] : { json: {} }),
    item: currentItem,
  };
  const fn = new Function(
    '$json',
    '$binary',
    '$input',
    '$env',
    '$',
    'require',
    'Buffer',
    'Math',
    'Date',
    'JSON',
    'Number',
    'String',
    'Boolean',
    'Array',
    'Object',
    `return (${expr});`
  );
  return fn(
    itemJson,
    itemBinary || {},
    $input,
    env,
    $,
    (mod) => {
      if (mod === 'crypto') return crypto;
      throw new Error(`Module '${mod}' not allowed in sandbox harness`);
    },
    Buffer,
    Math,
    Date,
    JSON,
    Number,
    String,
    Boolean,
    Array,
    Object
  );
}

function resolveTemplate(value, ctx) {
  if (typeof value === 'string') {
    if (value.startsWith('=')) {
      const raw = value.slice(1);
      // Exact single expression: ={{ expr }}
      const exactMatch = raw.match(/^\s*\{\{([\s\S]*?)\}\}\s*$/);
      if (exactMatch) {
        return evalExpression(exactMatch[1].trim(), ctx);
      }
      // Mixed string interpolation: =https://host/{{ $json.id }}/foo
      return raw.replace(/\{\{([\s\S]*?)\}\}/g, (_, expr) => {
        const res = evalExpression(expr.trim(), ctx);
        return res === undefined || res === null ? '' : String(res);
      });
    }
    return value;
  }
  if (Array.isArray(value)) {
    return value.map((v) => resolveTemplate(v, ctx));
  }
  if (value && typeof value === 'object') {
    const out = {};
    for (const [k, v] of Object.entries(value)) {
      out[k] = resolveTemplate(v, ctx);
    }
    return out;
  }
  return value;
}

async function runCodeNode(payload) {
  const { jsCode, mode, items, nodeOutputs, env } = payload;
  const safeRequire = (mod) => {
    if (mod === 'crypto') return crypto;
    throw new Error(`Module '${mod}' not allowed in sandbox harness`);
  };
  const thisCtx = { helpers: makeHelpers(items) };

  if (mode === 'runOnceForEachItem') {
    const results = [];
    for (let i = 0; i < items.length; i++) {
      const current = items[i];
      const lineage = current._lineage || null;
      const $itemAccessor = makeNodeAccessor(nodeOutputs, i, lineage);
      const $input = {
        all: () => items,
        first: () => (items.length > 0 ? items[0] : { json: {} }),
        item: current,
      };
      const fn = new AsyncFunction(
        '$input',
        '$json',
        '$binary',
        '$env',
        '$',
        'require',
        jsCode
      );
      const out = await fn.call(
        thisCtx,
        $input,
        current.json || {},
        current.binary || {},
        env,
        $itemAccessor,
        safeRequire
      );
      // Enforce real n8n v1.x runOnceForEachItem rule: MUST return a single object, never an Array
      if (Array.isArray(out)) {
        throw new Error(
          `Code doesn't return a single object [item ${i}]. An array of objects was returned. Use 'runOnceForAllItems' mode or return a single { json: ... } object.`
        );
      }
      if (!out || typeof out !== 'object') {
        throw new Error(
          `Code doesn't return an object [item ${i}]. 'runOnceForEachItem' must return { json: ... }.`
        );
      }
      const wrapped = 'json' in out ? out : { json: out };
      if (lineage && !wrapped._lineage) {
        wrapped._lineage = { ...lineage };
      }
      results.push(wrapped);
    }
    return results;
  }

  // Default: runOnceForAllItems
  const firstItem = items.length > 0 ? items[0] : { json: {}, binary: {} };
  const firstLineage = firstItem._lineage || null;
  const $ = makeNodeAccessor(nodeOutputs, 0, firstLineage);
  const $input = {
    all: () => items,
    first: () => (items.length > 0 ? items[0] : { json: {} }),
    item: firstItem,
  };
  const fn = new AsyncFunction('$input', '$json', '$binary', '$env', '$', 'require', jsCode);
  const out = await fn.call(
    thisCtx,
    $input,
    firstItem.json || {},
    firstItem.binary || {},
    env,
    $,
    safeRequire
  );
  if (!Array.isArray(out)) {
    throw new Error(
      `Code doesn't return an array. 'runOnceForAllItems' must return an array of { json: ... } items.`
    );
  }
  return out.map((entry, idx) => {
    const wrapped = entry && typeof entry === 'object' && 'json' in entry ? entry : { json: entry };
    if (!wrapped._lineage) {
      const src = items[idx] || firstItem;
      if (src && src._lineage) {
        wrapped._lineage = { ...src._lineage };
      }
    }
    return wrapped;
  });
}

async function main() {
  const raw = fs.readFileSync(0, 'utf8');
  const req = JSON.parse(raw);
  try {
    if (req.action === 'code') {
      const items = await runCodeNode(req);
      process.stdout.write(JSON.stringify({ ok: true, items }));
    } else if (req.action === 'resolve') {
      const resolved = resolveTemplate(req.value, {
        itemJson: req.itemJson || {},
        itemBinary: req.itemBinary || {},
        items: req.items || [],
        nodeOutputs: req.nodeOutputs || {},
        env: req.env || {},
        itemIndex: req.itemIndex || 0,
        lineage: req.lineage || null,
      });
      process.stdout.write(JSON.stringify({ ok: true, value: resolved }));
    } else if (req.action === 'syntax_check') {
      new AsyncFunction('$input', '$json', '$binary', '$env', '$', 'require', req.jsCode);
      process.stdout.write(JSON.stringify({ ok: true }));
    } else {
      throw new Error(`Unknown action: ${req.action}`);
    }
  } catch (err) {
    process.stdout.write(
      JSON.stringify({
        ok: false,
        error: err && err.message ? err.message : String(err),
        stack: err && err.stack ? err.stack : '',
      })
    );
    process.exitCode = 1;
  }
}

main();
