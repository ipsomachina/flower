(() => {
  "use strict";

  const english = typeof document !== "undefined" && document.documentElement.lang === "en";
  const ink = "#20252d";
  const accent = "#2a50cb";
  const tint = "#edf1ff";
  const paper = "#ffffff";
  const muted = "#535c69";
  const soft = "#cdd2db";
  const rust = "#a23b20";
  const warningTint = "#fff0e9";

  const englishLabels = {
    "Écriture":"Writes", "Du module au journal":"From module to log",
    "Vues réactives":"Reactive views", "Une jointure, deux lecteurs":"One join, two readers",
    "SQL réactif":"Reactive SQL", "Joindre deux collections":"Join two collections",
    "Un virement entre deux groupes":"A transfer across two groups",
    "Deux groupes prêts":"Both groups ready", "Préparation refusée":"Prepare rejected",
    "Système externe":"External system", "Lire un tarif ou transmettre un avis":"Fetch a rate or send a notice",
    "Lire un tarif":"Fetch a rate", "Notifier le partenaire":"Notify the partner",
    "Hors ligne":"Offline", "Livrer sans réseau":"Record a delivery offline",
    "Colis réaffecté":"Parcel reassigned", "Livraison confirmée":"Delivery confirmed",
    "Réponse perdue":"Lost response",
    "appel":"call", "Module Wasm":"Wasm module", "écrit en Rust":"written in Rust", "Moteur":"Engine",
    "Journal Raft":"Raft log", "Majorité 2 / 3":"Majority: 2 of 3", "Membre A":"Member A", "Chef":"Leader",
    "Membre B":"Member B", "Reçu et vues":"Receipt and views", "Requête":"Query", "Abonnés":"Subscribers",
    "Tâches":"Tasks", "projet lié":"linked project", "Projets":"Projects", "tâche + projet":"task + project",
    "Nom masqué":"Name hidden", "Deux abonnements à la même requête":"Two subscribers to the same query",
    "Le projet Atlas devient Orée":"Atlas is renamed Orée", "La requête relit ses dépendances":"The query rereads the data it depends on",
    "Alice reçoit le nouveau nom":"Alice receives the new name", "Tâche":"Task", "Projet":"Project",
    "Clé":"Key", "Nom":"Name", "Référence vers la clé primaire":"Reference to the primary key",
    "Résultat":"Result", "Résultat pour ces deux tâches":"Result for these two tasks",
    "INNER JOIN · 1 ligne":"INNER JOIN · 1 row", "LEFT JOIN · 2 lignes":"LEFT JOIN · 2 rows",
    "Groupe A":"Group A", "Groupe B":"Group B", "coordinateur":"coordinator", "Préparer":"Prepare",
    "Prêt":"Ready", "Valider":"Commit", "Refus":"Rejected", "Abandonner":"Abort",
    "Solde A · 100":"Balance A · 100", "Solde A · 83":"Balance A · 83", "Solde B · 0":"Balance B · 0",
    "Solde B · 17":"Balance B · 17", "Worker natif":"Native worker", "Transporteur":"Carrier",
    "Colis 42":"Parcel 42", "Barème v7":"Rate table v7", "Lecture":"Fetch", "Tarifs":"Rates",
    "Réponse":"Response", "En attente":"Pending", "Publication":"Publish", "Clé d’entrée":"Input key",
    "Tarif local":"Local rate", "L’entrée désigne une version du tarif":"The input specifies the rate table version",
    "12 € · v7":"€12 · v7", "Le worker lit le prix chez le transporteur":"The worker fetches the carrier’s rate",
    "Flower vérifie la clé avant publication":"Flower checks the key before publishing",
    "12 € ≤ 15 € · expédition autorisée":"€12 ≤ €15 · shipment approved",
    "Affecté à Alice":"Alice assigned", "File durable":"Durable queue", "Vide":"Empty", "Relais":"Worker",
    "API d’avis":"Carrier API", "Avis reçus":"Notice log", "Aucun":"None", "Avis de livraison":"Delivery notice",
    "Vérifier qui peut déclarer le colis livré":"Check who can mark the parcel delivered",
    "Livré":"Delivered", "Avis L42":"Notice L42", "État livré et avis validés ensemble":"Delivery and notice commit together",
    "Bail actif":"Lease held", "Clé L42":"Key L42", "L42 enregistré":"L42 recorded",
    "Premier appel · réponse perdue":"First call · response lost", "Nouvel essai":"Retry",
    "Même clé · un seul avis enregistré":"Same key · one notice on record",
    "Appareil · IndexedDB":"Device · IndexedDB", "Serveur Flower":"Flower server", "Vue d’Alice":"Alice’s view",
    "Colis à livrer":"Parcels to deliver", "Attribution":"Assignment", "Livraison":"Delivery", "Aucune":"None",
    "Contrôle":"Validation", "À vérifier":"Needs review", "Connexion disponible":"Online",
    "Sans réseau":"Offline", "Appareil toujours hors ligne":"Device still offline", "Refus reçu":"Rejected",
    "Refusée":"Rejected", "Connexion rétablie":"Back online", "Confirmée":"Confirmed", "Reçu perdu":"Receipt lost",
    "Fenêtre expirée sans preuve · à vérifier":"Retry window expired · needs review"
  };

  function localize(value) {
    return english ? englishLabels[value] ?? value : value;
  }

  const style = `
    .fm-diagram { display:block; width:100%; overflow:visible; font-family:inherit; background:#fff; }
    .fm-diagram text { font-family:inherit; font-style:normal; letter-spacing:0; }
    .fm-diagram .flow-pulse { opacity:0; animation:fm-travel 1.65s linear infinite paused; pointer-events:none; }
    #player.is-playing .fm-diagram .flow-pulse { opacity:1; animation-play-state:running; }
    @keyframes fm-travel { from {stroke-dashoffset:100} to {stroke-dashoffset:0} }
    @media (prefers-reduced-motion: reduce) {
      #player.is-playing .fm-diagram .flow-pulse { display:none; animation:none; }
    }`;

  function escape(value) {
    return String(value).replace(/&/g, "&amp;").replace(/</g, "&lt;")
      .replace(/>/g, "&gt;").replace(/"/g, "&quot;");
  }

  function text(x, y, value, options = {}) {
    const { anchor = "middle", size = 16, weight = 550, color = ink } = options;
    return `<text x="${x}" y="${y}" text-anchor="${anchor}" font-size="${size}" font-weight="${weight}" fill="${color}">${escape(localize(value))}</text>`;
  }

  function frame(x, y, w, h, active, radius = 8) {
    const fill = active === "error" ? warningTint : active ? tint : paper;
    const stroke = active === "error" ? rust : active ? accent : muted;
    return `<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="${radius}" fill="${fill}" stroke="${stroke}" stroke-width="${active ? 2.4 : 1.35}"/>`;
  }

  function card(x, y, w, h, title, detail, active = false) {
    const cx = x + w / 2;
    const cy = y + h / 2;
    const color = active === "error" ? rust : active ? accent : ink;
    return `<g>${frame(x, y, w, h, active)}${text(cx, cy + (detail ? -2 : 5.3), title, {size:16, weight:670, color})}${detail ? text(cx, cy + 16, detail, {size:14, weight:530, color:muted}) : ""}</g>`;
  }

  function route(d, active = false, secondary = false) {
    const color = active ? accent : secondary ? "#9198a4" : muted;
    const dash = secondary && !active ? ' stroke-dasharray="3 5"' : "";
    const base = `<path d="${d}" fill="none" stroke="${color}" stroke-width="${active ? 2.8 : 1.5}" stroke-linecap="round" stroke-linejoin="round"${dash}/>`;
    const motion = active ? `<path class="flow-pulse" d="${d}" pathLength="100" fill="none" stroke="#92b1ff" stroke-width="2.8" stroke-linecap="round" stroke-linejoin="round" stroke-dasharray="13 87"/>` : "";
    return base + motion;
  }

  function arrow(x, y, angle, active = false) {
    return `<path d="M-5 -3.2 L0 0 L-5 3.2" transform="translate(${x} ${y}) rotate(${angle})" fill="none" stroke="${active ? accent : muted}" stroke-width="${active ? 2.3 : 1.45}" stroke-linecap="round" stroke-linejoin="round"/>`;
  }

  function dot(x, y, active, r = 4) {
    return `<circle cx="${x}" cy="${y}" r="${active ? r + 1 : r}" fill="${active ? accent : paper}" stroke="${active ? ink : muted}" stroke-width="${active ? 2.3 : 1.3}"/>`;
  }

  function hint(x, y, label, options = {}) {
    return text(x, y, label, {size:14, weight:580, color:muted, ...options});
  }

  function writeDiagram(i) {
    const consensus = i === 2;
    const engine = i === 1;
    const published = i === 3;
    return [
      `<rect x="11" y="84" width="418" height="89" rx="12" fill="none" stroke="${soft}" stroke-width="1.5"/>`,
      route("M161 35 H279", i === 0 || engine), arrow(278,35,0,i < 2),
      route("M354 61 V71 Q354 76 348 76 H226 Q220 76 220 82 V118", engine || consensus), arrow(220,118,90,engine || consensus),
      route("M170 140 H130", consensus), arrow(130,140,180,consensus),
      route("M270 140 H310", false, true), arrow(310,140,0),
      route("M220 161 V191", published), arrow(220,191,90,published),
      hint(220,27,"appel"),
      card(12,9,149,52,"Module Wasm","écrit en Rust",i === 0),
      card(279,9,149,52,"Moteur","transaction",engine),
      hint(24,105,"Journal Raft",{anchor:"start"}), hint(415,105,"Majorité 2 / 3",{anchor:"end"}),
      card(23,120,105,40,"Membre A","",consensus),
      card(170,120,100,40,"Chef","",consensus),
      card(312,120,105,40,"Membre B",""),
      card(129,192,182,43,"Reçu et vues","",published)
    ].join("");
  }

  function viewsDiagram(i) {
    const rename = i === 1;
    const compute = i === 2;
    const deliver = i === 3;
    return [
      hint(69,26,"Sources"), hint(222,26,"Requête"), hint(371,26,"Abonnés"),
      route("M124 78 H131 Q139 78 145 87 L163 115", compute), arrow(163,115,56,compute),
      route("M124 169 H131 Q139 169 145 159 L163 132", rename || compute), arrow(163,132,-56,rename || compute),
      route("M276 115 L294 87 Q300 78 307 78 H316", i === 0 || deliver), arrow(316,78,0,i === 0 || deliver),
      route("M276 132 L294 159 Q300 169 307 169 H316", i === 0), arrow(316,169,0,i === 0),
      card(12,49,112,58,"Tâches","projet lié"),
      card(12,140,112,58,"Projets",i ? "Orée" : "Atlas",rename),
      card(163,96,113,56,"LEFT JOIN","tâche + projet",compute),
      card(316,49,112,58,"Alice",deliver ? "Orée" : "Atlas",i === 0 || deliver),
      card(316,140,112,58,"Karim","Nom masqué",i === 0),
      hint(220,231,["Deux abonnements à la même requête","Le projet Atlas devient Orée","La requête relit ses dépendances","Alice reçoit le nouveau nom"][i])
    ].join("");
  }

  function dataTable(x, y, w, heading, columns, rows, activeRow = -1) {
    const header = y + 34;
    const height = Math.max(94, 39 + 27 * rows.length);
    const pos = [x + 13, x + Math.round(w * 0.53)];
    const elements = [
      hint(x + w / 2,y - 9,heading),
      frame(x,y,w,height,false,7),
      `<path d="M${x} ${header}h${w}" stroke="${muted}" stroke-width="1"/>`
    ];
    columns.forEach((value, j) => elements.push(text(pos[j],y + 22,value,{anchor:"start",size:15,weight:680})));
    rows.forEach((row, r) => {
      const top = header + 2 + r * 27;
      if (r === activeRow) elements.push(`<rect x="${x+4}" y="${top}" width="${w-8}" height="25" rx="4" fill="${tint}" stroke="${accent}" stroke-width="1"/>`);
      row.forEach((value, j) => elements.push(text(pos[j],top + 18,value,{anchor:"start",size:15})));
    });
    return elements.join("");
  }

  function sqlDiagram(i, scenario) {
    const left = scenario === "left";
    const values = i === 0 ? [["shared","Alpha"]] : left ? [["a","Alpha"],["f","NULL"]] : [["a","Alpha"]];
    return [
      dataTable(12,46,177,"Tâches",["Tâche","Projet"],[["a","shared"],["f","NULL"]],i === 0 ? 0 : 1),
      route("M190 99 H249",true), arrow(249,99,0,true),
      dataTable(251,46,177,i === 0 ? "Projets" : "Résultat",i === 0 ? ["Clé","Nom"] : ["Tâche","Nom"],values,i === 0 ? 0 : left ? 1 : 0),
      hint(220,172,i === 0 ? "Référence vers la clé primaire" : "Résultat pour ces deux tâches"),
      card(59,184,322,47,i === 0 ? "tasks.project = projects._key" : left ? "LEFT JOIN · 2 lignes" : "INNER JOIN · 1 ligne","",true)
    ].join("");
  }

  function transactionDiagram(i, scenario) {
    const commit = scenario !== "abort";
    const decision = commit ? "Valider" : "Abandonner";
    const xA = 89;
    const xB = 351;
    return [
      card(12,7,154,49,"Groupe A","coordinateur",i === 0 || i === 2),
      card(274,7,154,49,"Groupe B","participant",i === 1 && !commit ? "error" : i === 1),
      route(`M${xA} 57 V192`,false,true),route(`M${xB} 57 V192`,false,true),
      route(`M${xA} 57 V84`,i === 0),
      hint(220,78,"Préparer"),route("M90 85 H350",i === 1),arrow(350,85,0,i === 1),
      hint(220,114,commit ? "Prêt" : "Refus",{color:!commit && i >= 1 ? rust : muted}),route("M350 121 H90",i === 1),arrow(90,121,180,i === 1),
      route(`M${xA} 121 V142`,i === 2),dot(xA,142,i === 2),
      hint(220,155,decision,{color:!commit && i >= 2 ? rust : muted}),route("M90 163 H350",i === 3),arrow(350,163,0,i === 3),
      route(`M${xA} 164 V193`,i === 3),arrow(xA,193,90,i === 3),
      route(`M${xB} 164 V193`,i === 3),arrow(xB,193,90,i === 3),
      card(18,195,142,40,`Solde A · ${i === 3 && commit ? "83" : "100"}`,"",i === 3),
      card(280,195,142,40,`Solde B · ${i === 3 && commit ? "17" : "0"}`,"",i === 3)
    ].join("");
  }

  function externalDiagram(i, scenario) {
    const heads = [
      hint(74,24,"Flower"), hint(220,24,"Worker natif"), hint(367,24,"Transporteur")
    ].join("");
    if (scenario === "notify") {
      return [
        heads,
        card(10,43,127,53,"Colis 42",i === 0 ? "Affecté à Alice" : "Livré",i === 0),
        route("M74 97 V123",i <= 1),arrow(74,123,90,i <= 1),
        card(10,125,127,53,"File durable",i === 0 ? "Vide" : "Avis L42",i === 1),
        route("M138 151 H164",i === 2 || i === 3),arrow(164,151,0,i >= 2),
        card(166,125,108,53,"Relais",i < 2 ? "En attente" : "Bail actif",i >= 2),
        route("M275 151 H302",i >= 2),arrow(302,151,0,i >= 2),
        card(304,125,126,53,"API d’avis",i < 2 ? "En attente" : "Clé L42",i >= 2),
        route("M367 124 V98",i === 3),arrow(367,98,-90,i === 3),
        card(304,43,126,53,"Avis reçus",i < 2 ? "Aucun" : "L42 enregistré",i === 3),
        hint(220,81,i === 3 ? "Nouvel essai" : "Avis de livraison"),
        card(41,197,358,37,["Vérifier qui peut déclarer le colis livré","État livré et avis validés ensemble","Premier appel · réponse perdue","Même clé · un seul avis enregistré"][i],"",i === 2 ? "error" : true)
      ].join("");
    }
    return [
      heads,
      card(10,43,127,53,"Colis 42","Barème v7",i === 0),
      route("M138 69 H164",i === 0),arrow(164,69,0,i === 0),
      card(166,43,108,53,"Lecture","reconcile",i === 1),
      route("M275 69 H302",i === 1),arrow(302,69,0,i === 1),
      card(304,43,126,53,"Tarifs","Version v7",i === 1),
      route("M367 97 V123",i === 1),arrow(367,123,90,i === 1),
      card(304,125,126,53,"Réponse",i ? "12 € · v7" : "En attente",i === 1),
      route("M303 151 H276",i === 2),arrow(276,151,180,i === 2),
      card(166,125,108,53,"Publication","Clé d’entrée",i === 2),
      route("M165 151 H139",i === 2),arrow(139,151,180,i === 2),
      card(10,125,127,53,"Tarif local",i < 2 ? "En attente" : "12 € · v7",i >= 2),
      route("M74 179 V186 Q74 191 80 191 H112 Q116 191 116 196",i === 3),
      card(41,197,358,37,["L’entrée désigne une version du tarif","Le worker lit le prix chez le transporteur","Flower vérifie la clé avant publication","12 € ≤ 15 € · expédition autorisée"][i],"",true)
    ].join("");
  }

  function offlineDiagram(i, scenario) {
    const reassigned = scenario === "reassigned";
    const uncertain = scenario === "unknown";
    const final = i === 3;
    const device = final ? (reassigned ? "Refus reçu" : uncertain ? "À vérifier" : "Confirmée") : i > 0 ? "En attente" : "Aucune";
    const server = final ? (reassigned ? "Refusée" : uncertain ? "Reçu perdu" : "Confirmée") : "À vérifier";
    return [
      `<rect x="11" y="13" width="194" height="205" rx="12" fill="none" stroke="${soft}" stroke-width="1.5"/><rect x="235" y="13" width="194" height="205" rx="12" fill="none" stroke="${soft}" stroke-width="1.5"/>`,
      hint(108,37,"Appareil · IndexedDB"), hint(332,37,"Serveur Flower"),
      route("M255 83 H185", i === 0), arrow(185,83,180,i === 0),
      route("M108 110 V146", i === 1), arrow(108,146,90,i === 1),
      route("M332 110 V146", i === 2), arrow(332,146,90,i === 2),
      route("M184 164 H255", final), arrow(255,164,0,final),
      route(uncertain && final ? "M255 188 H228" : "M255 188 H185", final, uncertain && final),
      uncertain && final ? `<path d="M215 184l8 8m0-8l-8 8" stroke="${rust}" stroke-width="2" stroke-linecap="round"/>` : arrow(185,188,180,final),
      card(33,55,150,55,"Vue d’Alice","Colis à livrer",i === 0),
      card(257,55,150,55,"Attribution",i > 1 && reassigned ? "Karim" : "Alice",i === 2),
      card(33,148,150,55,"Livraison",device,final && (reassigned || uncertain) ? "error" : i === 1 || final),
      card(257,148,150,55,"Contrôle",server,final && (reassigned || uncertain) ? "error" : final),
      hint(220,239,["Connexion disponible","Sans réseau","Appareil toujours hors ligne",uncertain ? "Fenêtre expirée sans preuve · à vérifier" : "Connexion rétablie"][i])
    ].join("");
  }
  const englishSteps = {
    "Le module reçoit l’appel": ["The call reaches the module", "The application calls a mutation in a Rust module compiled to Wasm."],
    "Le moteur prépare la transaction": ["The engine prepares the transaction", "The module checks the request. The engine collects the writes that must be applied together."],
    "Deux membres forment la majorité": ["Two members form a majority", "The Raft leader replicates the log entry. In a three-member group, two members are enough to commit it."],
    "Le résultat devient visible": ["The result becomes visible", "The client receives the mutation result. Views that depend on the changed data can now update."],
    "Alice et Karim s’abonnent": ["Alice and Karim subscribe", "Both follow tasks and their projects. Alice can read the project name. Karim’s permissions hide that field."],
    "Le projet change de nom": ["The project gets a new name", "Atlas becomes Orée. The task rows stay the same, but the query also depends on the projects table."],
    "Flower réévalue la requête": ["Flower reruns the query", "The join reads the task and its project again. Each subscriber’s permissions determine which fields they see."],
    "Chaque lecteur garde sa vue": ["Each reader gets their own view", "Alice sees Orée. The name stays hidden from Karim, so his visible result stays the same."],
    "Relier deux collections": ["Join two collections", "In the watched query, task “a” references project Alpha by its key, “shared”. Task “f” has no project because the reference allows NULL."],
    "Garder les correspondances": ["Keep matching rows", "INNER JOIN returns task “a” with the project name Alpha. Task “f” has no project, so it drops out of the result."],
    "Garder aussi la tâche sans projet": ["Keep the task without a project", "LEFT JOIN returns both tasks. Task “a” shows Alpha. The project name for task “f” is NULL."],
    "Demander le virement de 17": ["Request a transfer of 17", "The transaction debits 17 units from A and credits 17 to B. Group A owns the first step, so it records the request and coordinates the transfer."],
    "Préparer sans publier": ["Prepare the changes", "Each group prepares its part and records it in its log. Readers still see balances of 100 and 0."],
    "Inscrire la décision durable": ["Record the commit decision", "Both groups are ready. A records the decision to commit in its log so the groups can recover it after a crash."],
    "Appliquer dans chaque groupe": ["Apply the decision in each group", "The groups apply the decision independently. A reader can briefly see one side of the transfer before both balances reach 83 and 17."],
    "Signaler le refus": ["Report a rejected prepare", "A prepares the debit, but B rejects its part. Readers still see balances of 100 and 0."],
    "Inscrire l’abandon": ["Record the decision to abort", "The coordinator records the abort in its log. The groups can retrieve that decision after a crash."],
    "Libérer les préparations": ["Discard the prepared changes", "The groups discard any changes they prepared and release their locks. A keeps its 100 units and B stays at 0."],
    "Préparer la lecture du tarif": ["Specify the rate to fetch", "An adapter records the carrier’s announced rate table version, v7, in Flower. The Rust module looks up the parcel by key and uses its depot and rate version as the input for an external value."],
    "Interroger la source de référence": ["Read from the carrier", "The reconcile worker requests the v7 rate from the carrier’s API, which keeps historical rate tables. If the partner exposes a database, the worker can use a database driver to fetch the row instead."],
    "Rattacher la réponse à sa demande": ["Match the rate to its input", "The worker publishes €12 to Flower with the original input key. If the parcel now requires v8, Flower rejects the v7 result and the worker fetches the new rate."],
    "Décider avec le tarif disponible": ["Use the rate to approve shipping", "The Rust mutation reads the parcel and its ready rate from the same local snapshot. In this example, €12 falls below the €15 limit, so the mutation approves the shipment."],
    "Vérifier l’affectation du colis": ["Check the parcel assignment", "The Rust mutation asks the engine for parcel 42 by key. It checks that Alice, the courier assigned to that parcel, is the one reporting the delivery."],
    "Valider la livraison et son avis": ["Commit the delivery and its notice", "The mutation marks the parcel delivered and adds a job to a durable queue with the business identifier L42. The engine commits both changes together or rolls them both back."],
    "Appeler le partenaire après validation": ["Call the partner after commit", "The worker claims the job under a lease and sends notice L42 to the carrier’s API. In this example the carrier records the notice, but its response is lost."],
    "Retenter avec la même clé": ["Retry with the same key", "The next attempt sends L42 again. The carrier recognizes the key, acknowledges the notice it already recorded, and the worker completes the job."],
    "Alice consulte sa tournée": ["Alice checks her route", "While online, Alice receives her view of the parcels to deliver. The browser stores the latest result in IndexedDB."],
    "Elle marque un colis livré": ["She marks a parcel delivered", "While offline, the browser records Alice’s intent. She can still read her saved route and see that the delivery is awaiting confirmation."],
    "Le colis change de livreur": ["The parcel changes hands", "While Alice is offline, the server reassigns the parcel to Karim. Her device still shows the route it last received."],
    "Le serveur refuse la livraison": ["The server rejects the delivery", "When the connection returns, the module checks the current assignment. It rejects Alice’s action, and the browser records that decision."],
    "Le colis reste attribué à Alice": ["Alice keeps the parcel", "The assignment stays with Alice while she is offline. Her device keeps the delivery request pending."],
    "Le serveur confirme la livraison": ["The server confirms delivery", "Once the connection returns, the module checks the assignment and records the delivery. The receipt for the original key lets the browser show “Confirmed”."],
    "Garder la clé de la demande": ["Keep the original request key", "The parcel stays with Alice. Her device keeps the original key and arguments together so that it can resend the same request."],
    "Retrouver le reçu ou laisser l’issue ouverte": ["Recover the receipt or flag the action", "The response is lost after the request goes out. An identical retry during the deduplication window can retrieve the receipt. If the window closes without a receipt or other proof of delivery, the action stays marked “Needs review”."]
  };

  function step(title, description) {
    if (english) [title, description] = englishSteps[title];
    return {title, description};
  }

  const writeSteps = [
    step("Le module reçoit l’appel","L’application appelle une mutation du module Rust compilé en Wasm."),
    step("Le moteur prépare la transaction","Le module vérifie la demande. Le moteur rassemble les écritures à appliquer ensemble."),
    step("Deux membres forment la majorité","Le chef du groupe Raft réplique l’entrée du journal. Dans ce groupe de trois, deux membres suffisent pour la valider."),
    step("Le résultat devient visible","Le client reçoit le résultat de la mutation. Les vues qui dépendent des données modifiées peuvent se mettre à jour.")
  ];
  const viewSteps = [
    step("Alice et Karim s’abonnent","Tous deux suivent les tâches et leur projet. Alice voit le nom du projet, et les droits de Karim masquent ce champ."),
    step("Le projet change de nom","Atlas devient Orée. Les lignes de tâches restent identiques, mais leur requête dépend aussi de la table des projets."),
    step("Flower réévalue la requête","La jointure relit la tâche et le projet associé. Le résultat de chaque abonnement respecte les droits de son lecteur."),
    step("Chaque lecteur garde sa vue","Alice voit Orée. Pour Karim, le nom reste masqué et le résultat visible reste identique.")
  ];
  const sqlSource = step("Relier deux collections","Dans la requête suivie, la tâche « a » pointe vers la clé « shared » du projet Alpha. La tâche « f » peut rester sans projet, car sa référence accepte NULL.");
  const sqlVariants = [
    {id:"inner",label:"INNER JOIN",steps:[sqlSource,
      step("Garder les correspondances","INNER JOIN renvoie la tâche « a » avec le nom Alpha. La tâche « f », sans projet, reste absente du résultat.")
    ]},
    {id:"left",label:"LEFT JOIN",steps:[sqlSource,
      step("Garder aussi la tâche sans projet","LEFT JOIN renvoie les deux tâches. La tâche « a » affiche Alpha et la tâche « f » conserve sa ligne avec un nom de projet NULL.")
    ]}
  ];
  const transactionStart = step("Demander le virement de 17","La transaction demande un débit de 17 dans A et un crédit de 17 dans B. Le groupe de la première étape, A, enregistre la demande et coordonne les deux groupes.");
  const transactionVariants = [
    {id:"commit",label:"Deux groupes prêts",steps:[transactionStart,
      step("Préparer sans publier","Chaque groupe prépare sa partie et la conserve dans son journal. Les lecteurs voient encore les soldes de 100 et 0."),
      step("Inscrire la décision durable","Les deux groupes sont prêts. A inscrit la décision de valider dans son journal, d’où elle peut être reprise après une panne."),
      step("Appliquer dans chaque groupe","Chaque groupe applique la décision à son rythme. Une lecture entre les deux applications peut voir un seul côté du virement, puis les soldes atteignent 83 et 17.")
    ]},
    {id:"abort",label:"Préparation refusée",steps:[transactionStart,
      step("Signaler le refus","A prépare le débit, mais B refuse sa partie. Les lecteurs voient toujours les soldes de 100 et 0."),
      step("Inscrire l’abandon","Le coordinateur enregistre durablement la décision d’abandonner. Les groupes peuvent retrouver cette décision après une panne."),
      step("Libérer les préparations","Les groupes libèrent les préparations qu’ils détiennent. A conserve ses 100 unités et B reste à 0.")
    ]}
  ];
  const externalVariants = [
    {id:"import",label:"Lire un tarif",steps:[
      step("Préparer la lecture du tarif","Un adaptateur inscrit la version v7 annoncée par le transporteur dans Flower. Le module Rust lit le colis par sa clé et fournit son dépôt et cette version comme entrée d’une valeur externe."),
      step("Interroger la source de référence","Le worker reconcile demande le tarif v7 à l’API du transporteur, qui conserve ses barèmes par version. Pour une base partenaire, le même worker peut ouvrir une connexion avec son pilote et lire la ligne voulue."),
      step("Rattacher la réponse à sa demande","Le worker publie 12 € dans Flower avec la clé de l’entrée d’origine. Si le colis requiert déjà le barème v8, Flower écarte la réponse v7 et le worker reprend la lecture."),
      step("Décider avec le tarif disponible","La mutation Rust relit le colis et son tarif local prêt dans la même vue des données. Dans cet exemple, les 12 € respectent le plafond de 15 €, elle autorise l’expédition.")
    ]},
    {id:"notify",label:"Notifier le partenaire",steps:[
      step("Vérifier l’affectation du colis","La mutation Rust demande au moteur le colis 42 par sa clé. Elle vérifie que la personne qui déclare la livraison est bien Alice, sa livreuse affectée."),
      step("Valider la livraison et son avis","La mutation écrit l’état « livré » et ajoute un travail à une file durable avec l’identifiant métier L42. Le moteur valide les deux ensemble ou les annule ensemble."),
      step("Appeler le partenaire après validation","Le worker réclame le travail sous bail et envoie l’avis L42 à l’API du transporteur. Ici le partenaire enregistre l’avis, mais sa réponse se perd."),
      step("Retenter avec la même clé","Le travail est repris avec L42. Le partenaire reconnaît la clé qu’il a déjà enregistrée, renvoie son accusé et le worker peut terminer le travail.")
    ]}
  ];
  const offlineStart = [
    step("Alice consulte sa tournée","Avec du réseau, Alice reçoit sa vue des colis à livrer. Le navigateur en conserve le dernier résultat dans IndexedDB."),
    step("Elle marque un colis livré","Sans réseau, le navigateur enregistre l’intention. Alice peut relire sa vue et voit que l’action attend un retour du serveur.")
  ];
  const offlineVariants = [
    {id:"reassigned",label:"Colis réaffecté",steps:[...offlineStart,
      step("Le colis change de livreur","Pendant la coupure, le serveur réaffecte le colis à Karim. La vue conservée sur l’appareil d’Alice reflète encore son ancienne tournée."),
      step("Le serveur refuse la livraison","Au retour du réseau, le module vérifie l’attribution actuelle. Il refuse l’action d’Alice, et le navigateur enregistre ce refus.")
    ]},
    {id:"confirmed",label:"Livraison confirmée",steps:[...offlineStart,
      step("Le colis reste attribué à Alice","Pendant la coupure, le serveur conserve l’attribution à Alice. L’appareil garde la demande de livraison en attente."),
      step("Le serveur confirme la livraison","Au retour du réseau, le module vérifie l’attribution et enregistre la livraison. Le reçu associé à la clé d’origine permet au navigateur d’afficher « Confirmée ».")
    ]},
    {id:"unknown",label:"Réponse perdue",steps:[...offlineStart,
      step("Garder la clé de la demande","Le colis reste attribué à Alice. L’appareil conserve ensemble la clé d’origine et les arguments pour pouvoir renvoyer la même demande."),
      step("Retrouver le reçu ou laisser l’issue ouverte","La réponse se perd après l’envoi. Pendant la fenêtre de déduplication, un rejeu identique peut retrouver le reçu de confirmation. Si la fenêtre expire sans reçu ni preuve métier, l’action reste « À vérifier ».")
    ]}
  ];
  function mechanism(id, title, sectionTitle, steps, draw, variants) {
    title = localize(title);
    sectionTitle = localize(sectionTitle);
    if (variants) variants = variants.map(variant => ({...variant, label: localize(variant.label)}));
    const result = {
      id, title, sectionTitle, steps,
      render(stepIndex, variant) {
        const numeric = Number(stepIndex);
        const i = Number.isFinite(numeric) ? Math.min(steps.length - 1, Math.max(0, Math.trunc(numeric))) : 0;
        const scenario = variants && (variants.find(item => item.id === variant) || variants[0]);
        const current = (scenario ? scenario.steps : steps)[i];
        const heading = `${sectionTitle} — ${current.title}`;
        return `<svg xmlns="http://www.w3.org/2000/svg" class="fm-diagram" viewBox="0 0 440 245" role="img" aria-label="${escape(heading + ". " + current.description)}"><title>${escape(heading)}</title><desc>${escape(current.description)}</desc><style>${style}</style>${draw(i, scenario && scenario.id)}</svg>`;
      }
    };
    if (variants) result.variants = variants;
    return result;
  }

  window.FlowerMechanisms = [
    mechanism("write","Écriture","Du module au journal",writeSteps,writeDiagram),
    mechanism("views","Vues réactives","Une jointure, deux lecteurs",viewSteps,viewsDiagram),
    mechanism("sql","SQL réactif","Joindre deux collections",sqlVariants[0].steps,sqlDiagram,sqlVariants),
    mechanism("transaction","Transaction","Un virement entre deux groupes",transactionVariants[0].steps,transactionDiagram,transactionVariants),
    mechanism("external","Système externe","Lire un tarif ou transmettre un avis",externalVariants[0].steps,externalDiagram,externalVariants),
    mechanism("offline","Hors ligne","Livrer sans réseau",offlineVariants[0].steps,offlineDiagram,offlineVariants)
  ];
})();
