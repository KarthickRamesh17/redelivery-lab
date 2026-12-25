const paths = {
  activity:"M2 12h5l3-9 4 18 3-9h5",
  refresh:"M3 11a9 9 0 0 1 15-6l3 3m0-6v6h-6m6 5a9 9 0 0 1-15 6l-3-3m0 6v-6h6",
  box:"m3 7 9-5 9 5v10l-9 5-9-5zm0 0 9 5 9-5M12 22V12m-5-7.3 9 5",
  cart:"M2 3h2l3 13h12l3-10H5M9 20a1 1 0 1 0 0 .1m9-.1a1 1 0 1 0 0 .1",
  history:"M3 11a9 9 0 1 1 2 7M3 5v6h6m3-4v5l3 2",
  book:"M12 6c-2-2-6-2-10-2v14c4 0 8 0 10 2 2-2 6-2 10-2V4c-4 0-8 0-10 2v14",
  github:"M9 22v-3c-4 1-3-2-5-2m11 5v-4a3 3 0 0 0-.8-2.3c2.6-.3 5.5-1.3 5.5-5.7 0-1.3-.5-2.3-1.3-3.2.2-.5.5-1.7-.1-3.1 0 0-1-.3-3.3 1.2a12 12 0 0 0-6 0C6.7 3.4 5.7 3.7 5.7 3.7c-.6 1.4-.3 2.6-.1 3.1C4.8 7.7 4.3 8.7 4.3 10c0 4.4 2.9 5.4 5.5 5.7A3 3 0 0 0 9 18v1",
  shuffle:"M3 6h2c5 0 8 12 13 12h3m-4-4 4 4-4 4M3 18h2c2 0 3.5-2 4.5-3.5m5-7C16 6 17 6 18 6h3m-4-4 4 4-4 4",
  chevron:"M6 9l6 6 6-6",play:"M6 4q0-2 2-1l13 8q1.5 1 0 2L8 21q-2 1-2-1Z",
  info:"M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0M12 11v5m0-9v.5",
  link:"m10 14 4-4m-5-2 4-4a5 5 0 0 1 7 7l-4 4m-1 1-4 4a5 5 0 0 1-7-7l4-4",
  check:"m5 12 4 4L19 6",cross:"M6 6l12 12M6 18 18 6",
  store:"M4 5c0-4 16-4 16 0s-16 4-16 0v14c0 4 16 4 16 0V5M4 12c0 4 16 4 16 0",
  shield:"M12 2 3.5 5.5V11c0 5 3.2 8.8 8.5 11 5.3-2.2 8.5-6 8.5-11V5.5ZM8.5 12l2.2 2.2 4.5-4.5",
  stack:"m2 7 10-5 10 5-10 5zM2 12l10 5 10-5M2 17l10 5 10-5",
};

export function icon(name) {
  return '<svg aria-hidden="true" class="ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="' + paths[name] + '"/></svg>';
}

const colors = [
  ["#ffcb8c","#ff9d52","#e97632","#b74d21","#ffe0ba"],
  ["#a4d6ff","#6faffb","#4689e7","#2857a2","#d7edff"],
  ["#85e8cb","#51c5aa","#30a58c","#196a60","#d4fbec"],
  ["#d5b9ff","#b195f9","#8768d5","#573fab","#eee2ff"],
];

export function parcel(num, i) {
  const [top,light,mid,dark,tape] = colors[num-1];
  return `<svg aria-hidden="true" class="parcel" viewBox="0 0 108 108">
    <defs>
      <linearGradient id="l${i}" x1="0" x2=".85" y1="0" y2="1">
        <stop stop-color="${light}"/><stop offset="1" stop-color="${mid}"/>
      </linearGradient>
      <linearGradient id="r${i}" x1="0" x2=".95" y1="0" y2="1">
        <stop stop-color="${mid}"/><stop offset=".95" stop-color="${dark}"/>
      </linearGradient>
    </defs>
    <path fill="#05070b" opacity=".6" d="M2 76 53 53l53 23-52 27Z"/>
    <path fill="url(#l${i})" d="M10 28 54 50v47L10 75Z"/>
    <path fill="url(#r${i})" d="M54 50 98 28v47L54 97Z"/>
    <path fill="${top}" d="M10 28 54 6l44 22-44 22Z"/>
    <path fill="${tape}" d="M27 19 38 14l44 22-11 5Z"/>
    <path fill="${tape}" opacity=".75" d="M71 41v14l3-2 2 1 3-4 3-1V36Z"/>
    <path fill="none" stroke="#fff" opacity=".4" d="M10 28 54 50l44-22M54 50v47"/>
    <g transform="matrix(1 .5 0 1 16 41)">
      <rect width="23" height="16" rx="1" fill="#fffcf3"/>
      <path stroke="#30343c" d="M3 3v7m2-7v7m5-7v7m4-7v7m2-7v7m4-7v7M3 13h12"/>
      <path stroke="#30343c" stroke-width="2" d="M7.5 3v7m4.5-7v7m6-7v7"/>
    </g>
    <path stroke="#25293a" stroke-width="1.5" opacity=".55" d="m82 71 10-5m-8 1v-6m5 3v-6"/>
  </svg>`;
}
