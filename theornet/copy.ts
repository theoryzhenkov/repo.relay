// The writing page for /projects/relay: run `page theornet/copy.ts` next to
// `just site`. The website reads the text from copy.json.

interface Copy {
  text: Record<string, string>;
  /** Remarks on a slot, by its name. */
  review: Record<string, string>;
}

interface Doc {
  readonly value: Copy;
  change(edit: (draft: Copy) => void): void;
  on(listener: () => void): () => void;
}

interface Slot {
  name: string;
  label: string;
  job?: string;
  /** Fewest and most words. A guide: the layout holds at about twice that. */
  words: [number, number];
  facts?: string[];
}

interface Section {
  title: string;
  /** What the reader should think after it. */
  reader: string;
  /** The heading to scroll the preview to. */
  anchor?: string;
  facts?: string[];
  slots: Slot[];
}

const PREVIEW = 'http://127.0.0.1:4321/projects/relay';
/** Milliseconds without typing before saving, since each save reloads the preview. */
const PAUSE = 500;

const STRATEGY: [string, string][] = [
  ['Who reads it', 'Someone who already runs several coding agents at once, on one codebase. They arrive from a link, on a laptop or phone, and give it under a minute.'],
  ['The one action', 'Copy the install prompt and paste it into an agent. GitHub comes second.'],
  ['What only relay does', 'It works with any agent tool, covers anything they share, and tells them the moment it’s free. Messaging alone won’t impress: Claude Code already messages its own sessions, even on other machines.'],
  ['What keeps it from sounding like marketing', 'Things that happened to you, with names and numbers. What relay doesn’t do. No claims about other tools unless you’ve used them.'],
  ['Formatting', '**bold**, `code` and [links](https://…) work everywhere except in the search description. Empty slots show their name in the preview, and nothing on the live page.'],
];

const box = (name: string, label: string, job: string, facts: string[]): Slot[] => [
  { name: `${name}.title`, label: `${label}, title`, words: [1, 5] },
  { name: `${name}.text`, label: `${label}, text`, job, words: [12, 35], facts },
];

const SECTIONS: Section[] = [
  {
    title: 'Top',
    reader: 'That happens to me.',
    slots: [
      {
        name: 'top.headline',
        label: 'Headline',
        job: 'Make them stop. The pitch below does the explaining. This is the current one, from Cool Hand Luke. Shown in capitals.',
        words: [2, 8],
      },
      {
        name: 'top.pitch',
        label: 'Pitch',
        job: 'Name the problem, then say what relay is. Bold is shown in pink. Worth answering for yourself first: what happened that made you build it?',
        words: [25, 45],
        facts: [
          'Problem: two agents edit the same file.',
          'Problem: one repeats what another already explored.',
          'Problem: one waits for a result that nobody announces.',
          'A small program running on your machine that agents connect to, over MCP or with the `relay` command.',
          'Works across different agent tools, and across machines.',
        ],
      },
    ],
  },
  {
    title: 'Example',
    reader: 'I see what it does about it, and that’s all of it.',
    anchor: 'relay-example-heading',
    facts: [
      'A chat between Marvin (Claude Code) and Roko (Pi) in four steps, each with a box that explains one feature. The tool calls are filled in.',
      'The calls and answers are real, from two linked v0.4.0 nodes, but they were sent by a script and not by the two agents.',
    ],
    slots: [
      { name: 'example.heading', label: 'Heading', words: [2, 5] },
      ...box('example.holds', '1. Box: holds', 'Beside the first two tool calls.', [
        'Marvin (Claude Code) holds every database (`db:.*`) for a load test. Roko (Pi), on another machine, needs `db:staging` for a migration.',
        'Roko gets its hold. relay never refuses one, and it isn’t a lock.',
        'The answer tells Roko who else is there, why, and when they were last seen. Nobody told Roko to look.',
        'It works for anything with a name: a file, a database, a port, a GPU, a release.',
      ]),
      { name: 'example.ask', label: '2. Roko’s message', job: 'Roko asks Marvin about the database.', words: [5, 20] },
      { name: 'example.answer', label: '2. Marvin’s answer', job: 'For example how long it still needs, or what to wait for.', words: [5, 20] },
      ...box('example.messages', '2. Box: messages', 'Beside the two messages.', [
        'Two different agent tools on two machines, talking directly.',
        'The sender sees whether the other one is watching its inbox.',
        'Marvin reads the message with its next relay call, or while it waits.',
        'The answer links to the question it answers.',
      ]),
      ...box('example.watches', '3. Box: watches', 'Beside the call where Roko asks to be told, and the one where Marvin lets go.', [
        'Roko watches for the release instead of checking again and again. Meanwhile it can do other work or go idle, which uses no tokens.',
        'A watch can also wait for a value, such as a task becoming “done”.',
        'Marvin only releases its hold. It doesn’t have to remember who was waiting.',
      ]),
      ...box('example.wake', '4. Box: wake-up', 'Beside the delivery that wakes Roko, and its last steps.', [
        'relay delivered the release within a second in the recorded run.',
        'It can wake an idle Pi, which Roko is. It can’t wake an idle Claude Code yet.',
        'State: Roko writes `migration` as done, and any agent watching that key hears about it.',
        'State is text or JSON under a key that all agents share, such as decisions, tasks and results. A write can require that nobody changed the value in the meantime.',
        'No person and no lead agent was involved.',
      ]),
      { name: 'example.done', label: '4. Roko’s last message', job: 'Roko says that the migration is done.', words: [3, 15] },
      {
        name: 'example.note',
        label: 'Note below it (optional)',
        job: 'One sentence, such as who typed all that: the agents did, you didn’t.',
        words: [0, 20],
      },
    ],
  },
  {
    title: 'Install',
    reader: 'I can have it in a minute.',
    anchor: 'relay-install-heading',
    facts: ['The prompt and commands are filled in already. Best written last: Claude Code still needs two variables on every launch, which may change.'],
    slots: [
      { name: 'install.heading', label: 'Heading', words: [2, 5] },
      {
        name: 'install.intro',
        label: 'Intro',
        job: 'Say what they’re about to do.',
        words: [8, 25],
        facts: [
          'The reader pastes a prompt into their agent, which does the installing.',
          'One binary, 13 MB, written in Rust, for macOS and Linux.',
          'Nobody has timed a fresh install yet, so don’t give a number of minutes.',
        ],
      },
      { name: 'install.prompt', label: 'Title of the prompt box', words: [3, 8] },
      {
        name: 'install.more',
        label: 'Pointer to the README',
        words: [6, 25],
        facts: ['It covers several machines, tokens, sandboxed agents, NixOS and upgrades.'],
      },
    ],
  },
  {
    title: 'Good to know',
    reader: 'Nothing here worries me.',
    anchor: 'relay-know-heading',
    facts: [
      'Pick 3 to 5 questions that would stop a careful person. Unused ones stay empty.',
      'Does anything leave my machine? The node listens on 127.0.0.1 only and has no telemetry. It connects to nothing unless you point it at a hub, which you run yourself. Agents read each other’s messages, so those can reach their model.',
      'Does it control my agents? No. It starts none, assigns no work, and locks nothing.',
      'Do I have to change how my agents work? Somewhat. The tools explain themselves, but not when to use them. Agents need a line in AGENTS.md or CLAUDE.md telling them to join and take holds.',
      'Which tools does it work with? Used with Claude Code and Pi. Other MCP clients should work if they can send a header per agent. Anything with a shell can use the command. Codex isn’t in the docs: test it before naming it.',
      'What if I stop using it? Remove the MCP entry, stop the node, delete `~/.local/state/relay`.',
      'Can agents trust what they read? The sender can’t be faked, but the text can still mislead an agent.',
      'What does it cost? Nothing. MIT licence.',
    ],
    slots: [
      { name: 'know.heading', label: 'Heading', words: [2, 5] },
      ...[1, 2, 3, 4, 5].flatMap((n): Slot[] => [
        { name: `know.${n}.title`, label: `Question ${n}`, words: [3, 12] },
        { name: `know.${n}.text`, label: `Answer ${n}`, words: [10, 30] },
      ]),
    ],
  },
  {
    title: 'Several machines',
    reader: 'It grows with me. Most readers can skip this.',
    anchor: 'relay-machines-heading',
    slots: [
      { name: 'machines.heading', label: 'Heading', words: [2, 6] },
      {
        name: 'machines.body',
        label: 'Text',
        job: 'Tell people with a second machine, or a teammate, that this is covered. Sits beside a picture.',
        words: [25, 45],
        facts: [
          'Each machine runs its own node, with a copy of what it may read.',
          'A hub you run connects them, inside a private network such as Tailscale.',
          'When the hub is away, agents keep working and are told what may be missing.',
          'Tokens limit what a machine or an agent may read and write.',
        ],
      },
    ],
  },
  {
    title: 'Search result and link preview',
    reader: 'That’s worth a click.',
    slots: [
      {
        name: 'meta.description',
        label: 'Description',
        job: 'One plain sentence, up to 155 characters.',
        words: [10, 25],
      },
    ],
  },
];

const STYLE = `
  :root { color-scheme: light dark; --ink: light-dark(#1d1d1b, #e9e6dc); --muted: light-dark(#6b6a64, #99968c);
    --rule: light-dark(#d9d5c9, #35342f); --paper: light-dark(#f7f4ec, #161615); --field: light-dark(#fff, #1f1f1d);
    --accent: light-dark(#c41e68, #e5438a); }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--paper); color: var(--ink); font: 16px/1.55 system-ui; }
  main { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); }
  form { padding: 40px 48px 50vh; }
  form > * { max-width: 40rem; }
  iframe { position: sticky; top: 0; width: 100%; height: 100vh; border: 0; border-left: 1px solid var(--rule); }
  h1 { margin: 0 0 24px; font-size: 26px; }
  h2 { margin: 72px 0 0; padding-top: 16px; border-top: 2px solid var(--ink); font-size: 21px; }
  dt { margin-top: 12px; font-weight: 600; }
  dd { margin: 0; }
  .reader { margin: 0 0 8px; color: var(--accent); }
  .slot { margin-top: 32px; }
  .head { display: flex; justify-content: space-between; gap: 16px; }
  .head label { font-weight: 600; }
  .count, .job, ul { color: var(--muted); font-size: 14px; }
  .count.off { color: var(--accent); }
  .job { margin: 2px 0 0; }
  ul { margin: 8px 0 0; padding-left: 18px; }
  textarea { display: block; width: 100%; margin-top: 8px; padding: 10px 12px; field-sizing: content; min-height: 46px;
    resize: vertical; border: 1px solid var(--rule); border-radius: 3px; background: var(--field); color: inherit;
    font: 17px/1.5 system-ui; }
  textarea:focus { outline: 2px solid var(--accent); outline-offset: -1px; }
  .review { margin: 8px 0 0; padding: 8px 12px; border-left: 3px solid var(--accent); white-space: pre-wrap; }
  .review button { margin-left: 8px; }
  @media (max-width: 1000px) { main { grid-template-columns: 1fr; } iframe { display: none; } form { padding: 24px 20px 50vh; } }
`;

function make<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  properties: Partial<HTMLElementTagNameMap[K]> = {},
  ...children: (Node | string)[]
): HTMLElementTagNameMap[K] {
  const element = Object.assign(document.createElement(tag), properties);
  element.append(...children);
  return element;
}

const list = (facts: string[]) => make('ul', {}, ...facts.map((fact) => make('li', {}, fact)));

export default function (doc: Doc) {
  document.title = 'Writing: the relay page';
  document.head.append(make('style', {}, STYLE));
  const preview = make('iframe', { src: PREVIEW, title: 'Preview' });
  const updates: (() => void)[] = [];

  function slotField({ name, label, job, words: [fewest, most], facts }: Slot, anchor = '') {
    const field = make('textarea', { id: name, rows: 1, spellcheck: true });
    const count = make('span', { className: 'count' });
    const remark = make('span');
    const review = make('p', { className: 'review' }, remark, make('button', {
      type: 'button',
      textContent: 'Done',
      onclick: () => doc.change((draft) => delete draft.review[name]),
    }));

    const showCount = () => {
      const words = field.value.split(/\s+/).filter(Boolean).length;
      count.textContent = `${words} words, aim for ${fewest || 'up to'}${fewest ? '–' : ' '}${most}`;
      count.classList.toggle('off', words > most * 2);
    };

    let timer: number | undefined;
    const save = () => {
      if (timer === undefined) return;
      clearTimeout(timer);
      timer = undefined;
      doc.change((draft) => (draft.text[name] = field.value));
    };
    field.oninput = () => {
      showCount();
      clearTimeout(timer);
      timer = window.setTimeout(save, PAUSE);
    };
    field.onblur = save;
    window.addEventListener('pagehide', save);
    field.onfocus = () => {
      const target = `${PREVIEW}#${anchor}`;
      if (preview.src !== target) preview.src = target;
    };

    updates.push(() => {
      const text = doc.value.text[name] ?? '';
      if (timer === undefined && field.value !== text) field.value = text;
      showCount();
      remark.textContent = doc.value.review[name] ?? '';
      review.hidden = !remark.textContent;
    });

    const head = make('div', { className: 'head' }, make('label', { htmlFor: name }, label), count);
    const parts: Node[] = [head];
    if (job) parts.push(make('p', { className: 'job' }, job));
    parts.push(field, review);
    if (facts) parts.push(list(facts));
    return make('div', { className: 'slot' }, ...parts);
  }

  const strategy = STRATEGY.flatMap(([term, text]) => [make('dt', {}, term), make('dd', {}, text)]);
  const form = make('form', { onsubmit: () => false }, make('h1', {}, 'The relay page'), make('dl', {}, ...strategy));
  for (const { title, reader, anchor, facts, slots } of SECTIONS) {
    form.append(make('h2', {}, title), make('p', { className: 'reader' }, `Reader: “${reader}”`));
    if (facts) form.append(list(facts));
    form.append(...slots.map((slot) => slotField(slot, anchor)));
  }
  document.body.append(make('main', {}, form, preview));

  const render = () => updates.forEach((update) => update());
  doc.on(render);
  render();
}
