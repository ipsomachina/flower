(() => {
  "use strict";
  const {choose: t, english, remember, previous} = window.FlowerLocale;
  const lab = document.getElementById("rust-lab");
  const element = id => document.getElementById(id);
  const actors = [...lab.querySelectorAll("[data-actor]")];
  const lines = [...lab.querySelectorAll(".rust-lines li")];
  const reduced = window.matchMedia("(prefers-reduced-motion: reduce)");
  let actor = "Alice", step = 0, timer;
  function stop() {
    window.clearTimeout(timer);
    timer = undefined;
  }
  function chosen() {
    const accepted = actor === "Karim";
    if (english) return [
      ["Before the call", "The parcel is assigned to Karim.", "Alice’s screen may still show an old route. The server reads the current assignment when it runs the mutation."],
      ["Caller identity", "Flower recognizes " + actor + ".", "The server passes the authenticated principal to the module. The mutation reads the identity of the driver reporting the delivery."],
      ["Database lookup", "The database returns Karim.", "The assignments collection holds the record for COLIS-001. The module reads its driver as part of this mutation."],
      ["Business rule", accepted ? "Karim is the assigned driver." : "Alice is not the assigned driver.", accepted ? "The caller matches the assignment the module just read. The module can now prepare the delivery writes." : "The check fails. The module returns before it changes the assignment, the counters or the delivery record."],
      accepted
        ? ["Delivery confirmed", "Proof of delivery is on record.", "One commit removes the parcel from the route, updates the counters and records proof of delivery. The client receives confirmation."]
        : ["Delivery declined", "The parcel stays with Karim.", "The client receives PARCEL_REASSIGNED. The app can explain the refusal to Alice, and the parcel stays on Karim’s route."]
    ];
    return [
      ["Avant l’appel", "Le colis est affecté à Karim.", "L’écran d’Alice peut encore montrer une ancienne tournée. Le serveur consulte l’affectation au moment de la mutation."],
      ["Identité de l’appel", "Flower reconnaît " + actor + ".", "Le serveur fournit au module le principal authentifié. La mutation en extrait le nom de la personne qui tente de livrer."],
      ["Lecture dans Flower", "La base renvoie « Karim ».", "La collection assignments contient la ligne de COLIS-001. Le module en lit le conducteur dans cette mutation."],
      ["Règle métier", accepted ? "Karim est bien le conducteur." : "Alice et Karim sont différents.", accepted ? "L’identité authentifiée correspond à l’affectation lue. Le module peut préparer les écritures de livraison." : "La comparaison échoue. Le module quitte la mutation avant de toucher à l’affectation, aux compteurs ou à la preuve."],
      accepted
        ? ["Livraison confirmée", "Une preuve est enregistrée.", "La mutation retire le colis de la tournée et met à jour les compteurs et la preuve dans le même commit. Le client reçoit la confirmation."]
        : ["Livraison refusée", "Le colis reste chez Karim.", "Le client reçoit PARCEL_REASSIGNED. L’application peut expliquer le refus à Alice. La tournée de Karim conserve le colis."]
    ];
  }
  function render(announce = false) {
    const [kind, title, body] = chosen()[step];
    const end = step === 4;
    element("decision").dataset.outcome = end ? (actor === "Karim" ? "ok" : "denied") : "reading";
    element("decision-kind").textContent = kind;
    element("decision-title").textContent = title;
    element("decision-body").textContent = body;
    element("rust-final-label").textContent = !end ? t("Retourner le résultat", "Return the result") : actor === "Karim" ? t("Écrire la preuve et retourner la livraison", "Record proof and return the delivery") : t("Retourner le refus métier", "Return the business error");
    element("rust-final-code").textContent = !end ? "Result<Delivery, DeliveryFailure>" : actor === "Karim" ? "Ok(proof)" : "Err(DeliveryFailure::Reassigned)";
    lines.forEach((line, i) => {
      line.classList.toggle("passed", i < step);
      line.classList.toggle("active", i + 1 === step);
    });
    actors.forEach(button => button.setAttribute("aria-pressed", String(button.dataset.actor === actor)));
    element("rust-run").textContent = timer !== undefined ? "Pause" : end ? t("Rejouer avec ", "Replay as ") + actor : step ? t("Poursuivre", "Continue") : t("Exécuter avec ", "Run as ") + actor;
    element("rust-next").disabled = end;
    if (announce) element("rust-announce").textContent = kind + ". " + title;
  }
  function play() {
    if (step === 4) step = 0;
    step++;
    if (step < 4 && !reduced.matches) {
      timer = setTimeout(() => { timer = undefined; play(); }, 2300);
    }
    render(true);
  }
  actors.forEach(button => button.addEventListener("click", () => {
    stop(); actor = button.dataset.actor; step = 0; render(true);
  }));
  element("rust-run").addEventListener("click", () => {
    if (timer !== undefined) { stop(); render(); } else play();
  });
  element("rust-next").addEventListener("click", () => { stop(); step = Math.min(4, step + 1); render(true); });
  document.addEventListener("visibilitychange", () => { if (document.hidden) {stop(); render();} });
  reduced.addEventListener("change", () => { if (reduced.matches) {stop(); render();} });
  if ("IntersectionObserver" in window) {
    new IntersectionObserver(([entry]) => { if (!entry.isIntersecting) {stop(); render();} }).observe(lab);
  }
  const last = previous("business");
  if (last && (last.actor === "Alice" || last.actor === "Karim") && Number.isInteger(last.step) && last.step >= 0 && last.step <= 4) {
    actor = last.actor; step = last.step;
  }
  remember("business", () => ({actor, step}));
  render();
})();
