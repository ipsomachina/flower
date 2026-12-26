(() => {
  "use strict";
  const {choose: t, english, remember, previous} = window.FlowerLocale;
  const $ = id => document.getElementById(id);
  const icon = name => '<svg aria-hidden="true" focusable="false"><use href="#i-' + name + '"></use></svg>';
  const reduced = window.matchMedia("(prefers-reduced-motion: reduce)");

  const menu = $("menu"), nav = $("mast-nav");
  function setMenu(open) {
    nav.classList.toggle("open", open);
    menu.setAttribute("aria-expanded", String(open));
    menu.setAttribute("aria-label", open ? t("Fermer la navigation", "Close navigation") : t("Afficher la navigation", "Open navigation"));
    if (open) nav.querySelector("a").focus();
  }
  menu.addEventListener("click", () => setMenu(!nav.classList.contains("open")));
  nav.addEventListener("click", () => setMenu(false));
  nav.addEventListener("focusout", event => {
    if (nav.classList.contains("open") && event.relatedTarget && !nav.contains(event.relatedTarget) && event.relatedTarget !== menu) setMenu(false);
  });
  document.addEventListener("keydown", event => {
    if (event.key === "Escape" && nav.classList.contains("open")) { setMenu(false); menu.focus(); }
  });
  document.addEventListener("click", event => {
    if (nav.classList.contains("open") && !event.target.closest(".mast-inner")) setMenu(false);
  });

  let bloomPaused = reduced.matches;
  function bloom() {
    const paused = bloomPaused || reduced.matches;
    $("specimen").classList.toggle("still", paused);
    const button = $("bloom-motion");
    button.hidden = reduced.matches;
    button.innerHTML = icon(paused ? "play" : "pause");
    button.title = button.ariaLabel = paused ? t("Animer l’illustration", "Animate the illustration") : t("Mettre l’illustration en pause", "Pause the illustration");
  }
  $("bloom-motion").addEventListener("click", () => { bloomPaused = !bloomPaused; bloom(); });
  bloom();

  const steps = window.FlowerJourney.steps;
  const map = window.FlowerJourney.mount($("journey-map"));
  const speeds = [.5, 1, 1.5, 2];
  const journey = { index: 0, speed: 1, playing: false, timer: null, seen: false };
  const detail = { tab: 0, step: 0, variant: null, playing: false, timer: null };
  const mechanisms = window.FlowerMechanisms;
  const trackButtons = steps.map((step, index) => {
    const button = document.createElement("button");
    button.type = "button"; button.className = "track";
    button.title = (index + 1) + " · " + step.short;
    button.setAttribute("aria-label", t("Étape ", "Step ") + (index + 1) + t(" sur ", " of ") + steps.length + " · " + step.title);
    button.addEventListener("click", () => { stopJourney(); go(index, true); });
    $("tracks").append(button);
    return button;
  });
  const chapters = [
    {start: "subscribe", label: t("Ouvrir les tournées", "Open both routes")},
    {start: "dispatch", label: t("Réaffecter le colis", "Reassign the parcel")},
    {start: "refresh", label: t("Actualiser les écrans", "Update the screens")}
  ].map(chapter => {
    const index = steps.findIndex(step => step.id === chapter.start);
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = chapter.label;
    button.addEventListener("click", () => { stopJourney(); go(index, true); });
    $("chapters").append(button);
    return {index, button};
  });
  function transport(button, playing, ended, label) {
    const name = playing ? "Pause" : ended ? t("Rejouer", "Replay") : t("Lecture", "Play");
    button.innerHTML = icon(playing ? "pause" : ended ? "replay" : "play") + "<span>" + name + "</span>";
    button.setAttribute("aria-label", name + " · " + label);
  }
  function drawJourney() {
    const i = journey.index, step = steps[i];
    map.show(i, journey.playing);
    $("step-index").textContent = t("Étape ", "Step ") + String(i + 1).padStart(2, "0") + " / " + String(steps.length).padStart(2,"0");
    $("step-title").textContent = step.title;
    $("step-body").textContent = step.description;
    $("payload-kind").textContent = step.kind;
    $("payload-value").textContent = step.payload.replace(/ {2,}/g, "\n");
    trackButtons.forEach((b, n) => {
      b.classList.toggle("current", n === i); b.classList.toggle("done", n < i);
      if (n === i) b.setAttribute("aria-current","step"); else b.removeAttribute("aria-current");
    });
    $("prev").disabled = i === 0;
    $("next").disabled = i === steps.length - 1;
    transport($("play"), journey.playing, i === steps.length - 1, t("trajet de la mutation", "data flow"));
    const activeChapter = chapters.filter(chapter => chapter.index <= i).at(-1);
    chapters.forEach(chapter => chapter.button.setAttribute("aria-current",String(chapter === activeChapter)));
    const loading = step.screens === "loading", arrived = step.screens === "updated";
    for (const [user, hasParcel] of [["alice",!arrived],["karim",arrived]]) {
      const tag = $(user + "-parcel");
      tag.textContent = loading ? "…" : hasParcel ? "COLIS-001" : "[]";
      tag.classList.toggle("empty", loading || !hasParcel);
      $(user + "-count").textContent = loading ? t("En attente des données", "Waiting for data") : hasParcel ? t("1 colis", "1 parcel") : t("0 colis", "0 parcels");
      const card = tag.closest(".user-card");
      card.dataset.view = loading ? "loading" : hasParcel ? "parcel" : "empty";
      $(user + "-route-note").textContent = loading ? t("Chargement de la tournée…", "Loading the route…") : hasParcel ? t("À livrer", "To deliver") : t("Aucun colis à livrer", "No parcels to deliver");
      card.classList.toggle("arrived", arrived);
    }
  }
  function stopJourney() {
    clearTimeout(journey.timer); journey.playing = false;
    map.setPlaying(false);
    transport($("play"), false, journey.index === steps.length-1, t("trajet de la mutation", "data flow"));
  }
  function scheduleJourney() {
    clearTimeout(journey.timer);
    if (!journey.playing) return;
    journey.timer = setTimeout(() => {
      if (journey.index === steps.length - 1) { stopJourney(); return; }
      go(journey.index + 1);
    }, 6100 / speeds[journey.speed]);
  }
  function go(index, announce = false) {
    journey.index = Math.max(0, Math.min(steps.length-1, index));
    if (journey.index === steps.length-1) stopJourney();
    drawJourney();
    if (announce) $("step-announce").textContent = t("Étape ", "Step ") + (journey.index + 1) + ". " + steps[journey.index].title;
    scheduleJourney();
  }
  function playJourney(restart = false) {
    stopDetail(); journey.seen = true;
    if (restart || journey.index === steps.length-1) journey.index = 0;
    journey.playing = true; drawJourney(); scheduleJourney();
  }
  $("start").addEventListener("click", () => playJourney(true));
  $("play").addEventListener("click", () => journey.playing ? stopJourney() : playJourney());
  $("prev").addEventListener("click", () => { stopJourney(); go(journey.index-1, true); });
  $("next").addEventListener("click", () => { stopJourney(); go(journey.index+1, true); });
  function showSpeed() {
    const value = speeds[journey.speed], label = value.toLocaleString(english ? "en" : "fr") + "×";
    map.setSpeed(value); $("speed").textContent = label;
    $("speed").setAttribute("aria-label", t("Changer la vitesse de lecture, actuellement ", "Change playback speed, currently ") + label);
    scheduleJourney();
  }
  $("speed").addEventListener("click", () => {
    journey.speed = (journey.speed + 1) % speeds.length;
    showSpeed();
  });
  $("journey-map").addEventListener("click", event => {
    const node = event.target.closest("[data-node]");
    if (node) {
      const index = window.FlowerJourney.nodeStep(node.dataset.node, journey.index);
      if (index >= 0) { stopJourney(); go(index, true); }
    }
  });
  const dialog = $("large-map"), panel = $("console"), home = panel.parentNode;
  const anchor = document.createComment("trace");
  home.insertBefore(anchor,panel);
  $("expand-map").addEventListener("click", () => {
    if (dialog.open) { dialog.close(); return; }
    if (typeof dialog.showModal !== "function") return;
    dialog.append(panel); dialog.showModal();
    $("expand-map").setAttribute("aria-label",t("Réduire le schéma", "Close expanded diagram"));
    $("expand-map").title = t("Réduire le schéma", "Close expanded diagram");
  });
  dialog.addEventListener("close", () => {
    anchor.after(panel); $("expand-map").setAttribute("aria-label",t("Agrandir le schéma", "Expand diagram")); $("expand-map").title = t("Agrandir le schéma", "Expand diagram");
    $("expand-map").focus({preventScroll:true});
  });
  dialog.addEventListener("click", event => { if (event.target === dialog) dialog.close(); });
  panel.addEventListener("keydown", event => {
    if (event.key === "ArrowRight" || event.key === "ArrowLeft") {
      event.preventDefault(); stopJourney(); go(journey.index + (event.key === "ArrowRight" ? 1 : -1), true);
    }
  });

  const tabs = mechanisms.map((mech, i) => {
    const b = document.createElement("button"); b.type="button"; b.className="mech-tab"; b.setAttribute("role","tab");
    b.id = "tab-" + mech.id; b.setAttribute("aria-controls","player"); b.textContent = mech.title;
    b.addEventListener("click", () => selectMech(i));
    b.addEventListener("keydown", event => {
      const k = event.key, n = mechanisms.length;
      const next = k === "ArrowRight" ? (i + 1) % n : k === "ArrowLeft" ? (i+n-1) % n : k === "Home" ? 0 : k === "End" ? n-1 : null;
      if (next !== null) {event.preventDefault();selectMech(next);tabs[next].focus();}
    });
    $("mech-tabs").append(b); return b;
  });
  const docs = "../docs/";
  const sectionDocs = {
    write: [t("Lire le contrat des mutations", "Read how mutations work"), docs + "concepts/methods.html"],
    views: [t("Lire le contrat des abonnements", "Read how subscriptions work"), docs + "concepts/watches.html"],
    sql: [t("Voir les requêtes SQL prises en charge", "See the supported SQL queries"), docs + "guides/sql.html"],
    transaction: [t("Lire le protocole des transactions", "Read about the transaction protocol"), docs + "concepts/transactions.html"],
    external: [t("Voir comment écrire un worker", "Learn how to write a worker"), docs + "guides/workers.html#external-values"],
    offline: [t("Lire le guide du SDK navigateur", "Read the browser SDK guide"), docs + "guides/browser-client.html#pending-deliveries"]
  };
  $("follow-external").addEventListener("click", () => {
    const index = mechanisms.findIndex(mechanism => mechanism.id === "external");
    selectMech(index);
    tabs[index].focus({preventScroll: true});
  });
  function detailSteps() {
    const mech = mechanisms[detail.tab];
    return mech.variants?.find(v => v.id === detail.variant)?.steps || mech.steps;
  }
  function stopDetail() {
    clearTimeout(detail.timer); detail.playing=false;
    $("player").classList.remove("is-playing");
    transport($("detail-play"), false, detail.step === detailSteps().length - 1, t("mécanisme", "mechanism"));
  }
  function scheduleDetail() {
    clearTimeout(detail.timer);
    if (detail.playing) detail.timer=setTimeout(() => goDetail(detail.step+1),6500);
  }
  function drawDetail() {
    const mech=mechanisms[detail.tab], list=detailSteps(), step=list[detail.step];
    $("player").classList.toggle("is-playing",detail.playing);
    $("player").setAttribute("aria-labelledby","tab-"+mech.id);
    $("detail-count").textContent=t("Étape ", "Step ")+(detail.step+1)+" / "+list.length;
    $("detail-section").textContent=mech.sectionTitle;
    $("detail-title").textContent=step.title; $("detail-body").textContent=step.description;
    $("mech-figure-label").textContent=mech.title; $("detail-map").innerHTML=mech.render(detail.step,detail.variant);
    $("detail-prev").disabled=detail.step===0; $("detail-next").disabled=detail.step===list.length-1;
    transport($("detail-play"),detail.playing,detail.step===list.length-1,t("mécanisme", "mechanism"));
    [...$("detail-dots").children].forEach((button, i) => {
      button.title = list[i].title;
      button.setAttribute("aria-label", t("Étape ", "Step ") + (i + 1) + " · " + list[i].title);
      if (i === detail.step) button.setAttribute("aria-current", "step"); else button.removeAttribute("aria-current");
    });
    let [label, url] = sectionDocs[mech.id];
    if (mech.id === "external" && detail.variant === "notify") {
      label = t("Lire le contrat des files de travaux", "Read about durable job queues"); url = docs + "concepts/queues-timers.html#queues";
    }
    $("detail-source").textContent = label;
    $("detail-source").href = url;
    [...$("variants").children].forEach(b=>b.setAttribute("aria-pressed",String(b.dataset.scenario===detail.variant)));
    scheduleDetail();
  }
  function goDetail(index) {
    detail.step=Math.max(0,Math.min(detailSteps().length-1,index));
    if(detail.step===detailSteps().length-1) stopDetail();
    drawDetail();
  }
  function selectMech(i) {
    stopDetail();stopJourney(); detail.tab=i;detail.step=0;
    const mech=mechanisms[i];detail.variant=mech.variants?.[0]?.id || null;
    tabs.forEach((b,n)=>{b.setAttribute("aria-selected",String(i===n)); b.tabIndex=i===n?0:-1;});
    $("variants").replaceChildren(...(mech.variants||[]).map(v=>{
      const b=document.createElement("button");b.type="button";b.className="variant";b.dataset.scenario=v.id;b.textContent=v.label;
      b.addEventListener("click",()=>{stopDetail();detail.variant=v.id;drawDetail();});return b;
    }));
    $("detail-dots").replaceChildren(...detailSteps().map((s,n)=>{
      const b=document.createElement("button");b.type="button";b.className="detail-dot";b.setAttribute("aria-label",t("Afficher l’étape ", "Show step ")+(n+1));b.title=s.title;
      b.addEventListener("click",()=>{stopDetail();goDetail(n);});return b;
    }));
    drawDetail();
  }
  $("detail-prev").addEventListener("click",()=>{stopDetail();goDetail(detail.step-1);});
  $("detail-next").addEventListener("click",()=>{stopDetail();goDetail(detail.step+1);});
  $("detail-play").addEventListener("click",()=>{
    if(detail.playing){stopDetail();return;}
    stopJourney();
    if(detail.step===detailSteps().length-1) detail.step=0;
    detail.playing=true;drawDetail();
  });
  const last = previous("trace");
  const tabIndex = mechanisms.findIndex(item => item.id === last?.mechanism);
  selectMech(Math.max(0, tabIndex));
  if (last) {
    const currentMechanism = mechanisms[detail.tab];
    if (currentMechanism.variants?.some(variant => variant.id === last.variant)) detail.variant = last.variant;
    goDetail(last.detailStep || 0);
    journey.seen = true;
    const index = steps.findIndex(step => step.id === last.step);
    go(Math.max(0, index));
    if (Number.isInteger(last.speed) && last.speed >= 0 && last.speed < speeds.length) journey.speed = last.speed;
    showSpeed();
    if (last.codeOpen) document.querySelector(".watch-inspect").open = true;
  } else drawJourney();
  remember("trace", () => ({
    step: steps[journey.index].id, speed: journey.speed, mechanism: mechanisms[detail.tab].id,
    detailStep: detail.step, variant: detail.variant, codeOpen: document.querySelector(".watch-inspect").open
  }));
  if ("IntersectionObserver" in window) {
    const observer = new IntersectionObserver(entries=>{
      const state=entries[0];
      if(dialog.open) return;
      if(state.isIntersecting && state.intersectionRatio>.25 && !journey.seen && !reduced.matches){journey.seen=true;playJourney();}
      else if(!state.isIntersecting && journey.playing) stopJourney();
    },{threshold:[0,.3]});
    observer.observe(panel);
    new IntersectionObserver(entries=>{if(!entries[0].isIntersecting&&detail.playing)stopDetail();}).observe($("player"));
  }
  document.addEventListener("visibilitychange",()=>{if(document.hidden){stopJourney();stopDetail();}});
  reduced.addEventListener("change",()=>{bloomPaused=reduced.matches;bloom();if(reduced.matches){stopJourney();stopDetail();}});
})();
