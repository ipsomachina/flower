// Sweep a fan of curves across one petal, then repeat it around the seed head.
const shuffle = document.querySelector("figure button");
function flower(count, twist) {
  const size = 510 / count;
  let paths = "";
  for (let i = 0; i <= 52; i++) {
    const t = i / 52;
    const spread = size * (.45 - 1.8 * t);
    const bend = twist * Math.sin(Math.PI * (t + .05));
    const tip = 245 - 142 * t;
    paths += `<path d="M0 0 C${-size + bend} -65 ${-size + spread} ${-tip} ${bend} ${-tip}
        S${size + spread} -80 0 0Z" fill="${i ? "none" : "url(#wash)"}"/>`;
  }
  document.getElementById("petal").innerHTML = paths;
  document.getElementById("bloom").innerHTML = Array.from({ length: count }, (_, i) =>
    `<use href="#petal" stroke="currentColor" stroke-width=".86" transform="rotate(${i * 360 / count + 12})"/>`,
  ).join("");
}

document.getElementById("seeds").innerHTML = Array.from({ length: 200 }, (_, i) =>
  `<circle transform="rotate(${i * 137.508})" cx="${2.65 * Math.sqrt(i)}" r="2.4" fill="#261910" stroke="#f6f2e9"/>`,
).join("");
flower(7, 70);
shuffle.hidden = false;
shuffle.addEventListener("click", () => flower(5 + Math.floor(Math.random() * 7), Math.random() * 160 - 80));
