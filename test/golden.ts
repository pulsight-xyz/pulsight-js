import { readFileSync } from 'node:fs';

export interface GoldenFrame {
  name: string;
  frame: string;
  close: { code: number; reason: string } | null;
}

let cache: GoldenFrame[] | null = null;

export function loadGolden(): GoldenFrame[] {
  if (cache === null) {
    const file = new URL('./testdata/golden-frames.json', import.meta.url);
    const doc = JSON.parse(readFileSync(file, 'utf8')) as {
      frames: Array<{ name: string; frame?: string; close?: { code: number; reason: string } }>;
    };
    cache = doc.frames.map((f) => ({ name: f.name, frame: f.frame ?? '', close: f.close ?? null }));
  }
  return cache;
}

export interface GoldenCloseRule {
  close?: number;
  http?: string;
  action: string;
  except?: { action: string };
}

let closes: GoldenCloseRule[] | null = null;

export function loadGoldenCloses(): GoldenCloseRule[] {
  if (closes === null) {
    const file = new URL('./testdata/golden-frames.json', import.meta.url);
    const doc = JSON.parse(readFileSync(file, 'utf8')) as { closes?: GoldenCloseRule[] };
    if (doc.closes === undefined || doc.closes.length === 0) throw new Error('the golden file holds no close list');
    closes = doc.closes;
  }
  return closes;
}

export function goldenNamed(name: string): string {
  const g = loadGolden().find((f) => f.name === name);
  if (g === undefined || g.frame === '') throw new Error(`no golden frame is named ${name}`);
  return g.frame;
}

export function goldenWith(name: string, edit: (frame: Record<string, unknown>) => void): string {
  const frame = JSON.parse(goldenNamed(name)) as Record<string, unknown>;
  edit(frame);
  return JSON.stringify(frame);
}
