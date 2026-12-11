export const CONFIGS = [
  { name: "hash-r1000-seq",    kind: "hash",  input: { text: "wyrd-bench", rounds: 1000 },   conc: 1,  n: 2000,  warm: 200 },
  { name: "hash-r1000-c16",    kind: "hash",  input: { text: "wyrd-bench", rounds: 1000 },   conc: 16, n: 2000,  warm: 200 },
  { name: "hash-r100000-seq",  kind: "hash",  input: { text: "wyrd-bench", rounds: 100000 }, conc: 1,  n: 50,    warm: 5 },
  { name: "hash-r100000-c16",  kind: "hash",  input: { text: "wyrd-bench", rounds: 100000 }, conc: 16, n: 64,    warm: 5 },
  { name: "sleep-10ms-seq",    kind: "sleep", input: { ms: 10 },                             conc: 1,  n: 200,   warm: 20 },
  { name: "sleep-10ms-c16",    kind: "sleep", input: { ms: 10 },                             conc: 16, n: 3200,  warm: 20 },
  { name: "sleep-10ms-c256",   kind: "sleep", input: { ms: 10 },                             conc: 256,n: 12800, warm: 20 },
];
