// Decodes each case with socket.io-parser, the decoder of the Node server, and
// prints the cases where sioc read the text otherwise. Each case comes from
// `parser::differential` with what sioc read, and each line out is a JSON
// object with the index of the case and what the parser read.
import { readFileSync } from "node:fs";

import { Decoder } from "socket.io-parser";

type Reading = {
  ok: boolean;
  type?: number;
  nsp?: string;
  id?: string | null;
  data?: unknown;
  attachments?: number;
};

type Case = { text: string; attachments: number; sioc: Reading };

type Placeholder = { _placeholder: true; num: number };

/// Puts the placeholders back where the buffers went, so that both readings
/// show a payload as it was on the wire.
function placeholders(value: unknown, buffers: Buffer[]): unknown {
  if (Buffer.isBuffer(value)) {
    const placeholder: Placeholder = { _placeholder: true, num: buffers.indexOf(value) };
    return placeholder;
  }
  if (Array.isArray(value)) {
    return value.map((item) => placeholders(item, buffers));
  }
  if (value !== null && typeof value === "object") {
    const entries = Object.entries(value).map(([key, item]) => [key, placeholders(item, buffers)]);
    return Object.fromEntries(entries);
  }
  return value;
}

function read(test: Case): Reading {
  const decoder = new Decoder();
  let decoded: { type: number; nsp: string; id?: number; data?: unknown } | undefined;
  decoder.on("decoded", (packet) => {
    decoded = packet;
  });
  const buffers = Array.from({ length: test.attachments }, (_, num) => Buffer.from([num]));
  try {
    decoder.add(test.text);
    for (const buffer of buffers) {
      if (decoded !== undefined) {
        break;
      }
      decoder.add(buffer);
    }
  } catch {
    return { ok: false };
  }
  if (decoded === undefined) {
    return { ok: false };
  }
  // The decoder turns a binary packet into the plain one once its buffers are
  // in, and sioc reads it as the plain one with attachments.
  const binary = test.text.startsWith("5") || test.text.startsWith("6");
  return {
    ok: true,
    type: decoded.type >= 5 ? decoded.type - 3 : decoded.type,
    nsp: decoded.nsp,
    id: decoded.id === undefined ? null : String(decoded.id),
    data:
      decoded.type === 4 && decoded.data !== undefined
        ? refusal(decoded.data)
        : placeholders(decoded.data, buffers),
    attachments: binary ? buffers.length : 0,
  };
}

/// The value with its keys in order, so that only content tells two apart.
function canonical(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonical);
  }
  if (value !== null && typeof value === "object") {
    const keys = Object.keys(value).toSorted();
    return Object.fromEntries(
      keys.map((key) => [key, canonical((value as Record<string, unknown>)[key])]),
    );
  }
  return value;
}

/// sioc reads CONNECT_ERROR as a message and the rest of an object, and a
/// bare string as the message.
function refusal(data: unknown): unknown {
  if (typeof data === "string") {
    return { message: data };
  }
  return { message: "", ...(data as object) };
}

/// Whether both read the same, with sioc's numbers through the same JSON.
function same(sioc: Reading, js: Reading): boolean {
  return JSON.stringify(canonical(sioc)) === JSON.stringify(canonical(js));
}

const cases: Case[] = JSON.parse(readFileSync(process.argv[2], "utf8"));
for (const [index, test] of cases.entries()) {
  const js = read(test);
  if (!same(test.sioc, js)) {
    console.log(JSON.stringify({ index, js }));
  }
}
