// Eyes that write to each other, for /projects/relay. They are there for company
// between the text and don't explain anything.

const INK = '#141414';
const CREAM = '#eee9dc';
const BAYER = [0, 8, 2, 10, 12, 4, 14, 6, 3, 11, 1, 9, 15, 7, 13, 5] as const;

/** Small pictures for the bubbles, one character per cell. */
const GLYPHS = {
  ask: ['.###.', '#...#', '...#.', '..#..', '.....', '..#..'],
  yes: ['..#..', '..#..', '..#..', '..#..', '.....', '..#..'],
  heart: ['.....', '##.##', '#####', '#####', '.###.', '..#..'],
} as const;
type Glyph = keyof typeof GLYPHS;

interface Character {
  /** Place, as shares of the width and height. */
  x: number;
  y: number;
  /** Radius, as a share of the height. */
  size: number;
  color: string;
  /** How far the upper lid hangs, from 0 to 1. */
  lid?: number;
  lashes?: boolean;
  brow?: boolean;
  asleep?: boolean;
}

/** A message from one character to another, sent at `at` seconds. */
interface Letter {
  from: number;
  to: number;
  at: number;
  glyph: Glyph;
}

interface Group {
  cast: Character[];
  letters: Letter[];
  seconds: number;
}

const AMBER = '#f0a01e';
const LIME = '#b9e02f';
const PINK = '#e5438a';
const BLUE = '#5c73ff';
const RED = '#df3524';

const GROUPS: Record<string, Group> = {
  pair: {
    seconds: 13,
    cast: [
      { x: 0.24, y: 0.6, size: 0.27, color: AMBER, lid: 0.22 },
      { x: 0.76, y: 0.6, size: 0.27, color: LIME, lashes: true },
    ],
    letters: [
      { from: 0, to: 1, at: 2.2, glyph: 'ask' },
      { from: 1, to: 0, at: 6.4, glyph: 'heart' },
    ],
  },
  party: {
    seconds: 18,
    cast: [
      { x: 0.09, y: 0.6, size: 0.2, color: PINK, lashes: true },
      { x: 0.29, y: 0.7, size: 0.14, color: LIME },
      { x: 0.49, y: 0.56, size: 0.26, color: AMBER, brow: true },
      { x: 0.71, y: 0.7, size: 0.16, color: RED, lid: 0.4 },
      { x: 0.91, y: 0.6, size: 0.21, color: BLUE, asleep: true },
    ],
    letters: [
      { from: 0, to: 2, at: 1.6, glyph: 'ask' },
      { from: 2, to: 1, at: 4.6, glyph: 'ask' },
      { from: 1, to: 4, at: 7.6, glyph: 'yes' },
      { from: 4, to: 0, at: 11.4, glyph: 'heart' },
    ],
  },
};

const FLIGHT = 1.5;
const TYPING = 1.2;
const clamp = (value: number) => Math.min(1, Math.max(0, value));
const ease = (u: number) => clamp(u) ** 2 * (3 - 2 * clamp(u));

export function mountEyes({ ctx, canvas, w, h }: { ctx: CanvasRenderingContext2D; canvas: HTMLCanvasElement; w: number; h: number }) {
  const group = GROUPS[canvas.dataset.group ?? ''];
  if (!group) return undefined;
  const { cast, letters, seconds } = group;
  const cell = w < 700 ? 3 : 5;
  const [cols, rows] = [Math.ceil(w / cell), Math.ceil(h / cell)];
  const dark = document.documentElement.getAttribute('data-theme') === 'dark';
  const [line, ground] = dark ? [CREAM, INK] : [INK, CREAM];
  ctx.imageSmoothingEnabled = false;

  const put = (x: number, y: number, width: number, height: number, color: string) => {
    ctx.fillStyle = color;
    ctx.fillRect(Math.round(x) * cell, Math.round(y) * cell, width * cell, height * cell);
  };
  const each = (cx: number, cy: number, r: number, paint: (x: number, y: number, distance: number) => void) => {
    for (let y = Math.floor(cy - r); y <= cy + r; y++) {
      for (let x = Math.floor(cx - r); x <= cx + r; x++) paint(x, y, Math.hypot(x - cx, y - cy));
    }
  };

  const eyes = cast.map((character) => ({
    ...character,
    cx: Math.round(character.x * cols),
    cy: Math.round(character.y * rows),
    r: Math.round(Math.min(character.size * rows, (cols / cast.length) * 0.42)),
  }));

  /** Where a letter is, `u` of the way along its arc. */
  const flight = ({ from, to }: Letter, u: number): [number, number] => {
    const [a, b] = [eyes[from]!, eyes[to]!];
    const side = Math.sign(b.cx - a.cx);
    const [x0, x1] = [a.cx + side * a.r, b.cx - side * b.r];
    const [y0, y1] = [a.cy - a.r * 0.7, b.cy - b.r * 0.7];
    return [x0 + (x1 - x0) * u, y0 + (y1 - y0) * u - Math.sin(u * Math.PI) * (Math.min(y0, y1) - 7)];
  };

  const bubble = (x: number, y: number, color: string, glyph: Glyph) => {
    const [left, top] = [Math.round(x) - 5, Math.max(0, Math.round(y) - 5)];
    put(left + 1, top, 9, 10, color);
    put(left, top + 1, 11, 8, color);
    GLYPHS[glyph].forEach((row, dy) => {
      [...row].forEach((mark, dx) => mark === '#' && put(left + 3 + dx, top + 2 + dy, 1, 1, INK));
    });
  };

  const draw = (clock: number) => {
    const t = clock % seconds;
    ctx.clearRect(0, 0, w, h);
    const flying = letters.find(({ at }) => t >= at && t < at + FLIGHT);
    const position = flying && flight(flying, ease((t - flying.at) / FLIGHT));

    eyes.forEach((eye, index) => {
      const received = letters.find(({ to, at }) => to === index && t >= at + FLIGHT && t < at + FLIGHT + 2.6);
      const since = received ? t - received.at - FLIGHT : Infinity;
      const next = letters.find(({ from, at }) => from === index && t >= at - TYPING && t < at);
      const woken = !eye.asleep || letters.some(({ to, at }) => to === index && t >= at + FLIGHT);
      const dozing = eye.asleep && t > seconds - 1.5;

      // Surprise first, then a smile if it was a heart.
      const surprise = since < 0.9 ? 1 - since / 0.9 : 0;
      const smile = received?.glyph === 'heart' ? ease((since - 0.5) / 0.4) * (1 - ease((since - 2.2) / 0.4)) : 0;
      const blink = (clock * 0.23 + index * 0.37) % 1 < 0.035;
      const open = woken && !dozing && !blink;
      const r = eye.r;
      const cy = eye.cy - Math.round(surprise * 2);

      // Everyone follows the letter. Otherwise they glance about, or up to think.
      const idle = Math.floor(clock * 0.4 + index * 1.7);
      let look: [number, number] = [Math.sin(idle * 2.4), Math.cos(idle * 1.9) * 0.4];
      if (next) look = [eyes[next.to]!.cx > eye.cx ? 0.3 : -0.3, -0.9];
      if (position) {
        const [dx, dy] = [position[0] - eye.cx, position[1] - cy];
        const length = Math.hypot(dx, dy) || 1;
        look = [dx / length, dy / length];
      }

      each(eye.cx, cy, r * 1.7, (x, y, distance) => {
        const glow = (1 - distance / (r * 1.7)) * (open ? 0.42 : 0.2);
        if (glow > (BAYER[(y & 3) * 4 + (x & 3)]! + 0.5) / 16) put(x, y, 1, 1, eye.color);
      });
      const px = eye.cx + look[0] * r * 0.32;
      const py = cy + look[1] * r * 0.32;
      const pupil = r * (0.38 + surprise * 0.12);
      const lid = cy - r + (1 - surprise) * (eye.lid ?? 0) * r * 1.4;
      each(eye.cx, cy, r, (x, y, distance) => {
        if (distance > r) return;
        const cheek = cy + r - smile * r * 0.75 * (1 - ((x - eye.cx) / r) ** 2 * 0.5);
        const covered = !open || y < lid || y > cheek;
        const edge = distance > r - 1.2 || (open && (Math.abs(y - lid) < 0.5 || Math.abs(y - cheek) < 0.5));
        put(x, y, 1, 1, edge ? line : covered ? ground : Math.hypot(x - px, y - py) <= pupil ? INK : eye.color);
      });
      if (open) put(px - pupil * 0.5, py - pupil * 0.6, r > 9 ? 2 : 1, r > 9 ? 2 : 1, CREAM);
      if (!open) {
        for (let x = -r + 3; x <= r - 3; x++) put(eye.cx + x, cy + r * 0.3 * (1 - (x / r) ** 2), 1, 1, line);
      }
      if (eye.lashes) for (const x of [-0.5, 0, 0.5]) put(eye.cx + x * r, cy - r * (x ? 1.02 : 1.16) - 1, 1, 3, line);
      if (eye.brow) put(eye.cx - r * 0.6, cy - r - 4 - Math.round(surprise * 2), Math.round(r * 1.2), 2, line);

      // Three dots while it writes.
      if (next) {
        for (let dot = 0; dot < 3; dot++) {
          const hop = Math.sin(clock * 9 - dot) > 0.3 ? 1 : 0;
          put(eye.cx - 5 + dot * 4, cy - r - 9 - hop, 2, 2, eye.color);
        }
      }
    });
    if (flying && position) bubble(...position, eyes[flying.from]!.color, flying.glyph);
  };

  // Without motion, the picture rests on a letter in the air.
  draw(letters[0]!.at + FLIGHT / 2);
  return { frame: draw };
}
