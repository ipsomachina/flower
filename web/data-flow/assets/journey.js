/* Interactive map of a single-group Flower mutation. The host page owns playback. */
(() => {
  "use strict";

  const english = document.documentElement.lang === "en";
  const steps = [
    { id:"subscribe", phase:"read", screens:"loading", nodes:["alice","karim","watch"], flows:["-alice","-karim"],
      short: "Ouverture", title: "Alice et Karim ouvrent leur tournée", kind: "Deux requêtes",
      description: "Chaque téléphone ouvre un abonnement à la requête my_route. Les deux appels ont les mêmes arguments vides. Alice envoie son justificatif de connexion, Karim le sien. Chaque écran attend sa première réponse.",
      payload: "Alice → my_route({})     Karim → my_route({})" },
    { id:"read-context", phase:"read", screens:"loading", nodes:["watch","wasm","engine","store"],
      flows:["evaluate","prepare","scan"], cues:["L’abonnement appelle my_route après autorisation","Le module demande une lecture au moteur","Le moteur parcourt l’index par conducteur"],
      short: "Identités", title: "Flower lit la tournée de chaque personne", kind: "Lecture autorisée",
      description: "Le serveur authentifie chaque appel. Dans le module Wasm, my_route lit l’identité depuis son contexte et demande au moteur natif les colis de ce conducteur. Le moteur parcourt la plage correspondante de l’index et en garde la trace.",
      payload: "Index par conducteur · plage Alice / plage Karim" },
    { id:"initial-results", phase:"read", screens:"loading", nodes:["store","engine","wasm","watch"],
      flows:["-scan","-prepare","-evaluate"], cues:["L’index fournit les affectations du conducteur","Le moteur remet les lignes au module","my_route renvoie sa liste à l’abonnement"],
      short: "Résultats", title: "Les deux lectures donnent deux réponses", kind: "Résultat initial",
      description: "L’index donne COLIS-001 pour Alice et aucun colis pour Karim. Le serveur suit les deux plages consultées, même celle qui est vide. Il pourra ainsi détecter l’arrivée d’un colis dans la tournée de Karim.",
      payload: "Résultats côté serveur · Alice [COLIS-001] · Karim []" },
    { id:"initial-snapshot", phase:"read", screens:"initial", nodes:["watch","alice","karim"], flows:["alice","karim"],
      short: "Instantanés", title: "Les premiers résultats arrivent sur les téléphones", kind: "Instantanés SSE",
      description: "Chaque abonnement reçoit son premier événement, un instantané complet. Le SDK transmet la valeur à l’application. Alice voit COLIS-001 et Karim voit une tournée vide. Les deux flux restent ouverts.",
      payload: "Alice ← [COLIS-001]     Karim ← []" },
    { id:"dispatch", phase:"write", screens:"initial", nodes:["dispatch","wasm"], flows:["request"],
      short: "Dispatch", title: "Le dispatch confie le colis à Karim", kind: "Demande de mutation",
      description: "La personne chargée des affectations choisit Karim pour COLIS-001. Son poste appelle la mutation assign avec le colis et son nouveau conducteur. Les téléphones affichent encore leurs tournées précédentes.",
      payload: "COLIS-001 · Alice → Karim" },
    { id:"wasm", phase:"write", screens:"initial", nodes:["wasm","engine"], flows:["prepare"],
      short: "Wasm", title: "Le module vérifie qui peut réaffecter", kind: "Règle d’accès du module",
      description: "Dans le module Rust compilé en Wasm, la règle de la méthode assign exige que l’appelant soit le répartiteur. Une fois cet accès accordé, la méthode demande au moteur d’enregistrer Karim comme conducteur de COLIS-001.",
      payload: "Identité du répartiteur vérifiée · affectation proposée : Karim" },
    { id:"validate", phase:"write", screens:"initial", nodes:["engine","leader"], flows:["validate"],
      short: "Moteur", title: "Le moteur valide les effets", kind: "Préparation native",
      description: "Le moteur suit les lectures et les écritures, tient compte des opérations déjà préparées et vérifie les contraintes applicables. Il prépare les changements à inscrire au journal du groupe.",
      payload: "Affectation + modification de l’index par conducteur" },
    { id:"quorum", phase:"write", screens:"initial", nodes:["leader","peer"], flows:["append","vote"],
      short: "Quorum", title: "L’entrée du journal atteint une majorité", kind: "Réplication Raft",
      description: "Dans ce groupe de trois votants, le leader réplique l’entrée auprès de ses pairs. Sa propre copie et la confirmation d’un pair forment une majorité. Le troisième peut rattraper son retard.",
      payload: "Journal du leader + journal d’un pair · quorum 2/3" },
    { id:"apply", phase:"write", screens:"initial", nodes:["leader","store"], flows:["commit"],
      short: "État", title: "L’affectation et l’index changent ensemble", kind: "Application atomique",
      description: "Chaque membre applique l’entrée engagée lorsqu’il l’atteint. Sur le membre représenté, le colis passe à Karim et change de place dans l’index. Le leader peut répondre au dispatch après son application locale.",
      payload: "Index des tournées · − Alice / COLIS-001 · + Karim / COLIS-001" },
    { id:"refresh", phase:"write", screens:"initial", nodes:["store","watch","wasm","engine"],
      flows:["update","evaluate","prepare","scan"], cues:["Les plages suivies ont changé","Les droits permettent de relancer my_route","Le module redemande les colis au moteur","Le moteur relit les deux plages d’index"],
      short: "Suivi", title: "Le serveur relit les tournées autorisées", kind: "Abonnements",
      description: "Le changement touche les plages suivies pour Alice et Karim et réveille leurs abonnements. Le serveur revérifie les droits à la même révision. La requête Wasm redemande au moteur les colis de chaque conducteur.",
      payload: "Même requête « ma tournée » · deux identités" },
    { id:"deliver", phase:"write", screens:"initial", nodes:["watch","alice","karim"], flows:["alice","karim"],
      short: "SSE", title: "Chaque SDK reçoit la tournée de son conducteur", kind: "Événements serveur",
      description: "Le serveur envoie les résultats modifiés sur les deux flux SSE ouverts. Le SDK transmet à chaque application la nouvelle valeur de sa requête. Dans cet exemple à un seul colis, Alice reçoit une liste vide.",
      payload: "Alice ← []     Karim ← [COLIS-001]" },
    { id:"screens", phase:"write", screens:"updated", nodes:["alice","karim"], flows:[],
      short: "Écrans", title: "Les applications mettent leurs écrans à jour", kind: "Affichage",
      description: "Le code de chaque application met à jour son interface à réception de la valeur. Le colis disparaît de la tournée d’Alice et apparaît chez Karim, sans rechargement de page.",
      payload: "Tournées affichées · Alice 0 colis · Karim 1 colis" }
  ];

  if (english) {
    const copy = {
      subscribe: {
        short:"Subscribe", title:"Alice and Karim open their routes", kind:"Two requests",
        description:"Each phone subscribes to my_route. Both requests have the same empty arguments, but each driver sends their own credentials. Each screen waits for its first result.",
        payload:"Alice → my_route({})     Karim → my_route({})"
      },
      "read-context": {
        short:"Identity", title:"Flower reads each driver’s route", kind:"Authorized read",
        description:"The server authenticates each request. In the Wasm module, my_route reads the driver’s identity from the request context and asks the native engine for their parcels. The engine scans that driver’s index range and tracks the range it read.",
        payload:"Driver index · Alice’s range / Karim’s range",
        cues:["The authorized watch calls my_route","The module asks the engine to read","The engine scans the driver’s index range"]
      },
      "initial-results": {
        short:"Results", title:"The two reads return different routes", kind:"Initial query results",
        description:"The index returns COLIS-001 for Alice and no parcels for Karim. The server tracks both index ranges, including the empty one. When a parcel is first assigned to Karim, Flower can tell that his route needs another read.",
        payload:"Server results · Alice [COLIS-001] · Karim []",
        cues:["The index returns the driver’s assignments","The engine hands the rows to the module","my_route returns its list to the watch"]
      },
      "initial-snapshot": {
        short:"Snapshots", title:"The first results reach both phones", kind:"SSE snapshots",
        description:"Each watch receives a full snapshot as its first event. The SDK passes the value to the app. Alice sees COLIS-001 and Karim sees an empty route. Both event streams stay open.",
        payload:"Alice ← [COLIS-001]     Karim ← []"
      },
      dispatch: {
        short:"Dispatch", title:"The dispatcher assigns the parcel to Karim", kind:"Mutation request",
        description:"The dispatcher selects Karim for COLIS-001. Their workstation calls the assign mutation with the parcel and its new driver. Both phones still show their previous routes.",
        payload:"COLIS-001 · Alice → Karim"
      },
      wasm: {
        short:"Wasm", title:"The module checks who can reassign a parcel", kind:"Module access rule",
        description:"In the Rust module compiled to Wasm, the access rule for assign requires the dispatcher’s identity. Once access is granted, the method asks the engine to record Karim as the driver for COLIS-001.",
        payload:"Dispatcher identity verified · proposed assignment → Karim"
      },
      validate: {
        short:"Engine", title:"The engine validates the changes", kind:"Native preparation",
        description:"The engine tracks reads and writes, accounts for previously prepared operations and checks the applicable constraints. It prepares the changes for the group’s log.",
        payload:"Assignment + change to the driver index"
      },
      quorum: {
        short:"Quorum", title:"A majority commits the log entry", kind:"Raft replication",
        description:"In this group of three voters, the leader sends the entry to its peers. Its own copy and one peer’s acknowledgement make a majority. The third member can catch up later.",
        payload:"Leader’s log + one peer’s log · 2/3 quorum"
      },
      apply: {
        short:"Apply", title:"The assignment and index change together", kind:"Atomic apply",
        description:"Each member applies the committed entry when it reaches it. On the member shown, COLIS-001 moves to Karim and changes position in the index. The leader can reply to the dispatcher once it has applied the entry locally.",
        payload:"Route index · − Alice / COLIS-001 · + Karim / COLIS-001"
      },
      refresh: {
        short:"Refresh", title:"The server reads the authorized routes again", kind:"Active watches",
        description:"The update touches both drivers’ tracked index ranges and wakes their watches. The server rechecks each driver’s access at the same revision. The Wasm query asks the engine for each driver’s parcels again.",
        payload:"Same query, my_route · two identities",
        cues:["The tracked ranges changed","Access is rechecked before my_route runs","The module requests each driver’s parcels","The engine reads both index ranges again"]
      },
      deliver: {
        short:"SSE", title:"Each SDK receives its driver’s route", kind:"Server-sent events",
        description:"The server sends the changed results over the two open SSE streams. Each SDK passes the new query value to its app. With only one parcel in this example, Alice receives an empty list.",
        payload:"Alice ← []     Karim ← [COLIS-001]"
      },
      screens: {
        short:"Screens", title:"The apps update their screens", kind:"App display",
        description:"Each app updates its interface when the new value arrives. The parcel disappears from Alice’s route and appears on Karim’s screen without a page reload.",
        payload:"Displayed routes · Alice (0 parcels) · Karim (1 parcel)"
      }
    };
    for (const step of steps) Object.assign(step, copy[step.id]);
  }
  const labels = english ? {
    title:"The journey of COLIS-001 through Flower", voters:"Raft · 3 voters",
    quorum:"Raft · 2/3 quorum", loading:"Loading…", empty:"0 parcels",
    nodes:{dispatch:"Dispatch",wasm:"Wasm module",engine:"Native engine",leader:"Leader",
      peer:"Peer B",third:"Peer C",store:"State + index",watch:"Watches",alice:"Alice",karim:"Karim"}
  } : {
    title:"Trajet de COLIS-001 dans Flower", voters:"Raft · 3 votants",
    quorum:"Raft · quorum 2/3", loading:"Chargement…", empty:"0 colis",
    nodes:{dispatch:"Dispatch",wasm:"Module Wasm",engine:"Moteur natif",leader:"Leader",
      peer:"Pair B",third:"Pair C",store:"État + index",watch:"Abonnements",alice:"Alice",karim:"Karim"}
  };

  const large = {
    w: 940, h: 465,
    nodes: { dispatch: [103, 140], wasm: [258, 105], engine: [362, 220],
      leader: [503, 128], peer: [589, 77], third: [665, 135], store: [799, 216],
      watch: [545, 311], alice: [272, 365], karim: [785, 368] },
    scales: {dispatch:.97,wasm:1.04,engine:1.18,leader:1.01,peer:.78,third:.78,store:1.10,watch:1.12,alice:1.14,karim:1.14},
    routes: {
      request:[[128,135],[164,118],[194,132],[234,113]],
      evaluate:[[523,309],[486,291],[455,305],[423,290],[394,304],[316,267],[283,282],[202,245],[202,198],[185,190],[185,147],[237,122],[237,113]],
      prepare:[[283,113],[312,126],[274,145],[274,172],[336,201]],
      scan:[[389,225],[433,246],[477,225],[511,242],[584,208],[631,230],[688,204],[718,218],[766,196],[780,203]],
      validate:[[390,211],[439,188],[411,174],[475,143]],
      append:[[521,113],[557,96],[552,92],[573,82]],
      vote:[[582,90],[568,98],[572,101],[533,120]],
      catchup:[[524,129],[567,150],[597,135],[623,148],[650,135]],
      commit:[[518,141],[560,161],[604,161],[658,186],[694,170],[773,207]],
      update:[[781,227],[743,245],[713,232],[657,258],[669,264],[575,303]],
      alice:[[527,316],[486,335],[457,322],[399,349],[383,341],[301,378]],
      karim:[[563,317],[604,337],[637,321],[702,351],[717,344],[765,367]]
    }
  };
  const small = {
    w: 390, h: 518,
    nodes: {dispatch:[62,85],wasm:[232,76],engine:[92,185],
      leader:[215,207],peer:[294,145],third:[320,230],store:[88,303],
      watch:[244,342],alice:[86,433],karim:[290,433]},
    scales: {dispatch:.75,wasm:.76,engine:.84,leader:.80,peer:.62,third:.61,store:.77,watch:.79,alice:.83,karim:.83},
    routes: {
      request:[[84,80],[119,63],[150,78],[170,68],[188,77],[215,80]],
      evaluate:[[260,341],[291,326],[291,309],[323,294],[323,285],[371,262],[371,142],[350,132],[350,119],[324,107],[307,115],[297,110],[297,92],[273,81],[254,86]],
      prepare:[[216,83],[183,99],[194,105],[147,127],[163,135],[109,162],[106,175]],
      scan:[[74,185],[38,202],[28,197],[16,203],[16,240],[46,254],[34,260],[72,278],[74,293]],
      validate:[[112,180],[136,170],[160,182],[172,177],[200,192]],
      append:[[227,194],[243,186],[236,182],[279,159],[279,151]],
      vote:[[289,150],[289,162],[245,185],[250,188],[232,198]],
      catchup:[[231,210],[255,221],[272,213],[297,225],[306,221]],
      commit:[[202,214],[182,223],[192,229],[159,246],[168,251],[105,282],[104,293]],
      update:[[107,306],[139,320],[152,313],[177,325],[188,320],[224,337]],
      alice:[[231,345],[197,361],[184,356],[151,372],[163,378],[109,405],[107,428]],
      karim:[[258,345],[291,361],[306,354],[335,368],[317,377],[327,382],[308,391],[304,411],[296,422]]
    }
  };
  const stepIndex=new Map(steps.map((scene,index)=>[scene.id,index]));
  const destinations={
    alice:["initial-snapshot","screens"], karim:["initial-snapshot","screens"],
    watch:["read-context","refresh"], store:["initial-results","apply"], dispatch:["dispatch"],
    wasm:["read-context","wasm"],engine:["read-context","validate"],leader:["quorum"],peer:["quorum"],third:["quorum"]
  };
  function nodeStep(nodeName,currentIndex=0) {
    if(!Object.hasOwn(destinations,nodeName)) return -1;
    const ids=destinations[nodeName], currentPhase=steps[currentIndex]?.phase;
    return stepIndex.get(ids.find(id=>steps[stepIndex.get(id)].phase===currentPhase) || ids[0]);
  }
  const ice = "#8bc7ff", amber = "#f3bc75";
  const chassis = ["#97a9bb","#5b6d84","#354658","#a6b6c8"];
  const board = ["#607083","#364555","#293744","#8192a5"];
  const dark = ["#42566b","#2d3f51","#253340","#8095aa"];
  const chip = ["#b5c8db","#7b8fa6","#54667a","#d1ddeb"];
  let serial = 0;
  const poly = (points, fill, stroke, width=.9) =>
    `<polygon points="${points.map(p=>p.join(",")).join(" ")}" fill="${fill}" stroke="${stroke || "none"}" stroke-width="${width}" stroke-linejoin="round"/>`;
  const path = (d, ink, width=1, fill="none", extra="") =>
    `<path d="${d}" fill="${fill}" stroke="${ink}" stroke-width="${width}" stroke-linecap="round" stroke-linejoin="round" ${extra}/>`;
  const line = (x1,y1,x2,y2,ink,width=1) => path(`M${x1} ${y1}L${x2} ${y2}`,ink,width);
  const ellipse = (x,y,rx,ry,fill,stroke="none",width=1) =>
    `<ellipse cx="${x}" cy="${y}" rx="${rx}" ry="${ry}" fill="${fill}" stroke="${stroke}" stroke-width="${width}"/>`;
  const project = (x,y,z=0) => [+(x-y).toFixed(2),+((x+y)*.45-z).toFixed(2)];
  function box(x,y,z,w,d,h,colors) {
    const [top,left,right,stroke]=colors, a=project(x,y,z+h),b=project(x+w,y,z+h),
      c=project(x+w,y+d,z+h),e=project(x,y+d,z+h);
    return poly([e,c,project(x+w,y+d,z),project(x,y+d,z)],left,stroke) +
      poly([b,project(x+w,y,z),project(x+w,y+d,z),c],right,stroke) + poly([a,b,c,e],top,stroke);
  }
  function surface(points, ink, width=1) {
    return path(points.map((p,i)=>(i?"L":"M")+project(...p).join(" ")).join(""),ink,width);
  }
  function base(w,d,lamp=true) {
    let s=box(-w/2,-d/2,1,w,d,4,dark)+box(-w/2,-d/2,5,w,d,2,board);
    for (const x of [-w/2+3,w/2-3]) for (const y of [-d/2+3,d/2-3]){
      const [a,b]=project(x,y,7.3);
      s+=ellipse(a,b,1.25,.62,"#d1dce7");
    }
    if(lamp) s+=surface([[-w/2+5,d/2+.1,3],[-w/2+12,d/2+.1,3]],ice,1.3);
    return s;
  }
  function dispatchScreen(x,y,s) {
    return `<g transform="translate(${x} ${y}) scale(${s})">`+
      poly([[-24,-36],[18,-41],[23,-37],[-20,-31]],"#aeb9c3","#c1cad3")+
      poly([[18,-41],[23,-37],[23,-8],[18,-11]],"#455365","#97a4b0")+
      poly([[-24,-36],[18,-41],[18,-11],[-24,-6]],"#647485","#b3bec7")+
      poly([[-21,-33],[15,-37],[15,-15],[-21,-11]],"#162738","#343f4e")+
      path("M-17 -28l6 -.7m3 -.4l10 -1.2",ice,1.8)+
      path("M-17 -23l12 -1.4m-12 5.4l7 -.8","#718191",1.3)+
      path("M2 -19l4 -4 3 2 4 -5",ice,1.4)+
      path("M-15 -9l4 -.5","#d7dfe7",1.2)+"</g>";
  }
  function dispatchDesk() {
    let s=base(44,28)+box(-7,-5,7,12,10,3,chassis)+box(-3,-7,10,6,6,10,dark);
    s+=dispatchScreen(0,-11,.91);
    s+=box(-4,8,7.1,19,7,1,chassis);
    for (let i=0;i<5;i++) s+=surface([[-2+i*3.1,10,8.2],[-2+i*3.1,12.5,8.2]],"#343f4e",.85);
    s+=box(-19,-8,7,6,7,7,dark)+surface([[-16,-5,14],[-16,-5,23]],ice,1.2);
    s+=ellipse(...project(-16,-5,23),1.25,1.25,ice);
    return s;
  }
  function phone() {
    let s=base(32,23)+box(-8,-4,7,18,8,2,dark);
    s+=path("M-13 -50l21 -5q2 -.5 4 1l4 2 -1 42q0 2 -2 3l-22 5 -4 -2z","#adb8c2",1,"#536274");
    s+=path("M-15 -46q0 -3 3 -4l20 -5q3 -.7 3 3v40q0 3 -3 4l-20 5q-3 .5 -3 -3z","#c1cad3",1.3,"#a6b1bc");
    s+=path("M-12 -45l20 -4.8v35l-20 4.8z","#4d5c6e",.8,"#17293b");
    s+=line(-4,-49.3,1,-50.5,"#5a6a7c",1.2)+line(-3,-8.8,1,-9.8,"#5f6f80",1.1);
    s+=`<g data-phone-loading>${[-7,-2,3].map((x,i)=>ellipse(x,-28-i*1.1,1.35,1.35,["#bdc7d0","#8d9ba9","#5e6e7f"][i])).join("")}</g>`;
    s+=`<g data-phone-ready>${path("M-9 -41l6 -1.4m2 -.4 4 -.9","#9daab5",1.4)+path("M-9 -37l13 -3.1","#576678",.85)}</g>`;
    s+=`<g data-screen-parcel transform="translate(-8 -4)">${poly([[4,-26],[9,-29],[14,-27],[9,-24]],ice,ice,.5)+poly([[4,-26],[9,-24],[9,-17],[4,-20]],"#639ad1",ice,.5)+poly([[9,-24],[14,-27],[14,-20],[9,-17]],"#476c99",ice,.5)}</g>`;
    s+=`<g data-phone-empty>${ellipse(-2,-24,4.2,4.2,"none","#8f9daa",.8)+line(-3.8,-23.8,-.4,-24.5,"#b0bbc4",1)}</g>`;
    return s;
  }
  function wasm() {
    let s=base(42,33)+box(-16,-12,7,32,24,4,dark)+box(-13,-10,11,26,20,23,chassis)+
      box(-14,-11,34,28,22,3,chip);
    s+=surface([[-7,-1,37.5],[-5,4,37.5],[-2,-1,37.5],[1,3,37.5],[4,-4,37.5]],"#3e4b5b",1.8);
    for(let i=0;i<4;i++) s+=surface([[-8+i*4.4,10,27],[-8+i*4.4,10,18]],"#343f4e",1.45);
    for(let i=0;i<2;i++) s+=surface([[13,-5,22+i*4],[13,5,22+i*4]],"#7a8a99",1.3);
    return s;
  }
  function engine() {
    let s=base(43,38);
    for(let i=-12;i<=12;i+=4){
      s+=surface([[i,12,8],[i,16,8],[i,17,7]],"#b8c2cb",1.4);
      s+=surface([[13,i,8],[17,i,8],[19,i,7]],"#93a0ad",1.4);
    }
    s+=box(-13,-12,8,26,24,6,chassis)+box(-12,-11,14,24,22,4,dark)+box(-10,-9,18,20,18,3,chip);
    s+=surface([[-6,-4,21.2],[1,-4,21.2],[1,1,21.2],[6,1,21.2]],"#505f70",1.15);
    s+=surface([[-6,0,21.2],[-3,0,21.2],[-3,4,21.2],[4,4,21.2]],"#697c93",.9);
    return s;
  }
  function cylinder(leader) {
    let s=base(leader?32:29,leader?28:25);
    const r=leader?24:21;
    for(let i=0;i<3;i++){
      const y=-11-i*7.9;
      s+=path(`M${-r} ${y-3}a${r} 8 0 0 1 ${r*2} 0v5a${r} 8 0 0 1 ${-r*2} 0z`,"#92a0ac",.75,["#3f4c5c","#505f70","#627283"][i]);
      s+=ellipse(0,y-3,r,7.4,i===2?"#abb6c0":"#7e8e9c","#b1bcc5",.65);
      s+=line(-r*.64,y+3,-r*.45,y+4, i===1?ice:"#b7cbdf",1);
    }
    s+=ellipse(0,-30,r*.58,3.8,"none","#6d7e8e",.9);
    s+=ellipse(0,-30,3.2,1.2,leader?ice:"#768696");
    return s;
  }
  function store() {
    let s=base(42,34)+box(-16,-12,7,32,24,9,chassis)+box(-15,-11,17,30,22,8,chip);
    for (const z of [11,21]){
      s+=surface([[-11,12,z],[6,12,z]],"#3b4857",1.7);
      s+=surface([[7,12,z],[10,12,z]],ice,1.5);
    }
    s+=surface([[-10,-4,25.3],[-10,4,25.3],[6,4,25.3]],"#546375",1.1);
    s+=surface([[-6,-5,25.3],[-6,0,25.3],[9,0,25.3]],"#546375",1.1);
    return s;
  }
  function antenna() {
    let s=base(37,31)+box(-11,-9,7,22,18,7,chassis)+box(-8,-7,14,16,14,5,dark);
    s+=poly([[-11,-14],[0,-51],[11,-14],[7,-14],[0,-38],[-7,-14]],"#778797","#bdcfdf",1);
    s+=path("M-6 -23l10 -7 -6 -5m-2 6 8 6m-12 4 14 -1","#c8d9eb",1);
    s+=line(0,-50,0,-58,ice,1.5)+ellipse(0,-55,2.4,2.4,ice);
    s+=path("M-5 -58q-4 4 0 8m10 -8q4 4 0 8m-14 -11q-7 7 0 14m18 -14q7 7 0 14","#abc5dd",1.3);
    return s;
  }
  const devices={dispatch:dispatchDesk,wasm,engine,leader:()=>cylinder(true),peer:()=>cylinder(false),
    third:()=>cylinder(false),store,watch:antenna,alice:phone,karim:phone};

  function mount(element) {
    const id="fj-"+(++serial);
    const media=window.matchMedia("(prefers-reduced-motion: reduce)");
    let layout, svg, tracks=[], raf=0, last=0, phase=0, step=0, playing=false, speed=1, dead=false;
    let cue, cueText, cueCount, shownLeg=-1;
    function titleX(key) { return key==="third"&&layout===small?7:0; }
    function makeNode(key) {
      const [x,y]=layout.nodes[key], s=layout.scales[key], mini=layout===small;
      const label=key==="peer"||key==="third"?"minor":"";
      const dy=(key==="peer"||key==="third"?20:key==="leader"?26:29)*s, sx=titleX(key);
      const textSize=mini?(label?11.2:13.6):(label?13:16);
      const subtitle=["alice","karim","store"].includes(key);
      return `<g class="fj-node" data-node="${key}" transform="translate(${x} ${y})">
        <g transform="scale(${s})">${ellipse(5,9,47,16,`url(#${id}-shadow)`,"none")}
        <ellipse class="fj-halo" cx="0" cy="4" rx="43" ry="17"/>
        ${devices[key]()}</g>
        <text class="fj-label ${label}" x="${sx}" y="${dy+textSize*.57}" font-size="${textSize}" text-anchor="middle">${labels.nodes[key]}</text>
        ${subtitle?`<text class="fj-state" data-state="${key}" x="${sx}" y="${dy+textSize*.57+(mini?15:18)}" font-size="${mini?10.3:12.4}" text-anchor="middle"></text>`:""}
      </g>`;
    }
    function background() {
      const {w,h}=layout, m=layout===small;
      const notch=m?16:27, top=m?10:11, bottom=h-(m?15:18);
      const outline=`M9 ${top+notch}l${notch} -${notch}H${w-32}l22 10v${bottom-top-25}l-26 15H31l-22 -13z`;
      let pins="";
      for (const [x,y] of [[22,top+notch],[w-25,top+15],[w-27,bottom-13],[26,bottom-12]]){
        pins+=ellipse(x,y,2,1.5,"#333f4d","#6a7b8c",.7)+line(x-1,y+.5,x+1,y-.5,"#627384",.6);
      }
      let group;
      if(m) group=path("M185 153l94 -44 71 33 12 88 -24 22 -61 -5 -93 -44z","#6b7d94",1,"#2c3949",'fill-opacity=".34" stroke-dasharray="3 5"');
      else group=path("M449 124l129 -65 117 54 14 29 -41 22 -74 2 -26 12 -111 -36z","#6b7d94",1,"#2c3949",'fill-opacity=".34" stroke-dasharray="3 5"');
      return `<rect width="${w}" height="${h}" fill="#171c24"/>
        ${path(outline,"#394657",1,"#1f2732")}
        <path d="${outline}" fill="url(#${id}-grid)" stroke="none"/>
        <path d="${outline}" fill="url(#${id}-wash)" stroke="none"/>
        ${group}${pins}
        <g class="fj-key" transform="translate(${m?324:494} ${m?79:53})">
        <text data-quorum text-anchor="middle" fill="#c4d0de" font-size="${m?10:12}">${labels.voters}</text>
        ${m?path("M-3 5l-13 25 -9 5","#8796a4",.7):path("M14 7l19 9 9 -4","#8796a4",.7)}</g>`;
    }
    function makeTracks() {
      return Object.entries(layout.routes).map(([key,points])=>{
        const d=points.map((p,i)=>(i?"L":"M")+p.join(" ")).join("");
        const onlyOnRead=key==="evaluate"||key==="scan"?" fj-read-lane":"";
        return `<g class="fj-track${onlyOnRead}" data-edge="${key}"><path class="fj-rim" d="${d}"/><path class="fj-wire" d="${d}"/><g class="fj-arrow"><path d="M-3.5 -2.7L1 0l-4.5 2.7" fill="none" stroke="currentColor" stroke-width="1.7"/></g><g class="fj-order" visibility="hidden"><title></title><circle r="7"/><text text-anchor="middle" y="3.1"></text></g><g class="fj-packet"><path d="M-8 0H-3" stroke="currentColor" stroke-opacity=".55" stroke-width="1.3"/><path d="M-3 -2.5L2 -2.5 5 0 2 2.5 -3 2.5z" fill="currentColor"/></g></g>`;
      }).join("");
    }
    function transformAt(track, fraction, reverse=false) {
      const pos=track.length*(reverse?1-fraction:fraction), a=track.path.getPointAtLength(Math.max(0,pos-1)),
        b=track.path.getPointAtLength(Math.min(track.length,pos+1)), p=track.path.getPointAtLength(pos);
      const angle=Math.atan2(b.y-a.y,b.x-a.x)*180/Math.PI+(reverse?180:0);
      return `translate(${p.x} ${p.y}) rotate(${angle})`;
    }
    function routeNotes() {
      const mini=layout===small;
      const pos=mini?[[112,377],[331,343]]:[[394,325],[703,326]];
      const progress=`<g class="fj-sequence" visibility="hidden" transform="translate(${mini?26:34} ${mini?28:37})" font-size="${mini?10:12.5}">
        <text data-cue-count fill="${ice}"></text><text data-cue-text x="${mini?29:38}" fill="#e1edf6"></text></g>`;
      return progress+pos.map(([x,y],i)=>`<text class="fj-flow-note" data-flow-note="${i?"karim":"alice"}" text-anchor="middle" x="${x}" y="${y}" font-size="${mini?9.8:11.5}"></text>`).join("");
    }
    function build() {
      const rect=element.getBoundingClientRect();
      const next=rect.width>0&&rect.width<595?small:large;
      if(dead||layout===next) return;
      layout=next;
      const {w,h}=layout;
      const style=`
        .fj-label{font-family:var(--sans,"Helvetica Neue"),Arial,sans-serif}
        .fj-key,.fj-state,.fj-flow-note,.fj-sequence,.fj-order{font-family:SFMono-Regular,Menlo,Monaco,Consolas,"Liberation Mono",monospace}
        .fj-flow-note{fill:#dde6ef;paint-order:stroke;stroke:#1e2631;stroke-width:3px;stroke-linejoin:round;pointer-events:none}
        .fj-label,.fj-state{paint-order:stroke;stroke:#1e2631;stroke-width:4px;stroke-linejoin:round}
        .fj-label{fill:#d1dae4;font-weight:650;letter-spacing:-.25px}.fj-label.minor{fill:#aebdcd;font-weight:500}
        .fj-key{letter-spacing:.1px}.fj-state{fill:#b0bfd0}.fj-state.fj-has{fill:${ice}}.fj-state.fj-old{fill:${amber}}
        .fj-node .fj-halo{fill:none;stroke:none}.fj-node.fj-on .fj-halo{fill:#91c5ff;fill-opacity:.09;stroke:#8bc7ff;stroke-width:1;stroke-opacity:.72;stroke-dasharray:3 3}
        .fj-node.fj-on .fj-label{fill:#c9e6ff}.fj-track{color:${ice}}
        .fj-rim,.fj-wire{fill:none;stroke-linecap:round;stroke-linejoin:round}
        .fj-rim{stroke:#111822;stroke-width:4.7}.fj-wire{stroke:#66788a;stroke-width:1.5}
        .fj-track[data-edge="catchup"] .fj-wire{stroke-dasharray:2.5 3.8;stroke:#637184}
        .fj-track.fj-on .fj-rim{stroke:#6caaf1;stroke-opacity:.30;stroke-width:6.5}
        .fj-track.fj-on .fj-wire{stroke:currentColor;stroke-width:2.2}
        .fj-read-lane:not(.fj-on){visibility:hidden}
        .fj-order circle{fill:#283a50;stroke:#8bb0cf;stroke-width:1}
        .fj-order text{fill:#deefff;font-size:9.5px;font-weight:650}
        .fj-sequenced:not(.fj-current) .fj-wire{stroke:#789abc;stroke-width:1.75}
        .fj-sequenced:not(.fj-current) .fj-rim{stroke-opacity:.13}
        .fj-current .fj-order circle{fill:#8bc7ff}.fj-current .fj-order text{fill:#1e2631}
        .fj-arrow{color:#8190a2}.fj-track.fj-on .fj-arrow{color:inherit}.fj-packet{display:none}.fj-track.fj-on .fj-packet{display:block}
      `;
      element.innerHTML=`<svg xmlns="http://www.w3.org/2000/svg" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" class="flower-journey-map" style="display:block;width:100%;height:auto;max-width:100%;" role="img" aria-labelledby="${id}-title ${id}-desc">
       <title id="${id}-title">${labels.title}</title><desc id="${id}-desc"></desc>
       <defs><style>${style}</style>
       <pattern id="${id}-grid" x="0" y="0" width="46" height="21" patternUnits="userSpaceOnUse"><path d="M-23 0l46 21M0 0l46 21m-23 -21l46 21M-23 21L23 0m-23 21L46 0m-23 21L69 0" fill="none" stroke="#879bb5" stroke-opacity=".15" stroke-width=".66"/><circle cx="23" cy="10.5" r=".75" fill="#a1b6ce" fill-opacity=".29"/></pattern>
       <radialGradient id="${id}-wash" cx="53%" cy="37%" r="67%"><stop stop-color="#7796b9" stop-opacity=".025"/><stop offset="1" stop-color="#0c1017" stop-opacity=".35"/></radialGradient>
       <radialGradient id="${id}-shadow" cx="47%" cy="50%" r="54%"><stop stop-color="#06090e" stop-opacity=".86"/><stop offset=".58" stop-color="#101722" stop-opacity=".72"/><stop offset="1" stop-color="#141a23" stop-opacity="0"/></radialGradient></defs>
       ${background()}${makeTracks()}${routeNotes()}${Object.keys(layout.nodes).sort((a,b)=>layout.nodes[a][1]-layout.nodes[b][1]).map(makeNode).join("")}</svg>`;
      svg=element.firstElementChild;
      cue=svg.querySelector(".fj-sequence");cueText=cue.querySelector("[data-cue-text]");cueCount=cue.querySelector("[data-cue-count]");
      tracks=Array.from(svg.querySelectorAll("[data-edge]"),g=>{
        const p=g.querySelector(".fj-wire"), key=g.dataset.edge;
        return {key,g,path:p,length:p.getTotalLength(),packet:g.querySelector(".fj-packet"),arrow:g.querySelector(".fj-arrow"),badge:g.querySelector(".fj-order")};
      });
      render();
    }
    function paintPackets() {
      const scene=steps[step], count=scene.cues?.length||0;
      const progress=count?((phase*count+.22)%count):0;
      const leg=Math.floor(progress);
      if(count&&shownLeg!==leg){
        shownLeg=leg;
        cueText.textContent=scene.cues[leg];
        cueCount.textContent=(leg+1)+"/"+count;
        for(const tr of tracks) tr.g.classList.toggle("fj-current",tr.order===leg);
      }
      for(const tr of tracks){
        if(!tr.g.classList.contains("fj-on")) continue;
        let fraction=(phase+.42)%1;
        if(count){
          tr.packet.style.visibility=tr.order===leg?"visible":"hidden";
          fraction=progress-leg;
        }else if(tr.key==="append"||tr.key==="vote"){
          const second=tr.key==="vote";
          // Acknowledgement follows the outbound journal entry on a separate wire.
          const cycle=(phase+.20)%1;
          tr.packet.style.visibility=(second?cycle>=.54:cycle<.5)?"visible":"hidden";
          fraction=second?Math.max(0,Math.min(1,(cycle-.54)/.44)):Math.min(1,cycle/.5);
        }else tr.packet.style.visibility="visible";
        tr.packet.setAttribute("transform",transformAt(tr,fraction,tr.reverse));
      }
    }
    function render() {
      if(!svg) return;
      const scene=steps[step], {nodes,flows,screens}=scene;
      shownLeg=-1;
      cue.setAttribute("visibility",scene.cues?"visible":"hidden");
      svg.querySelector("desc").textContent=scene.title+". "+scene.description;
      const quorum=svg.querySelector("[data-quorum]");
      quorum.textContent=step>=stepIndex.get("quorum")?labels.quorum:labels.voters;
      quorum.setAttribute("fill",scene.id==="quorum"?ice:"#c4d0de");
      for(const g of svg.querySelectorAll("[data-node]")){
        const key=g.dataset.node;
        g.classList.toggle("fj-on",nodes.includes(key));
        if(key==="store"){
          const text=g.querySelector("[data-state]"), assignedToKarim=step>=stepIndex.get("apply");
          text.textContent=assignedToKarim?"COLIS-001 → Karim":"COLIS-001 → Alice";
          text.classList.toggle("fj-has",assignedToKarim);text.classList.toggle("fj-old",!assignedToKarim);
        }
        if(key==="alice"||key==="karim"){
          const loading=screens==="loading", has=(key==="alice"&&screens==="initial")||(key==="karim"&&screens==="updated"),old=key==="alice"&&has;
          const text=g.querySelector("[data-state]");
          text.textContent=loading?labels.loading:has?"COLIS-001":labels.empty;
          text.classList.toggle("fj-old",old); text.classList.toggle("fj-has",has&&!old);
          g.querySelector("[data-phone-loading]").style.visibility=loading?"visible":"hidden";
          g.querySelector("[data-phone-ready]").style.visibility=loading?"hidden":"visible";
          g.querySelector("[data-phone-empty]").style.visibility=!loading&&!has?"visible":"hidden";
          const parcel=g.querySelector("[data-screen-parcel]");
          parcel.style.visibility=has?"visible":"hidden";
          if(has) {
            parcel.querySelectorAll("polygon").forEach((side,i)=>{side.setAttribute("fill",(old?[amber,"#c38a4c","#82562f"]:[ice,"#639ad1","#476c99"])[i]);side.setAttribute("stroke",old?amber:ice);});
          }
        }
      }
      for(const tr of tracks){
        tr.reverse=flows.includes("-"+tr.key);
        tr.g.classList.toggle("fj-on",tr.reverse||flows.includes(tr.key));
        tr.arrow.setAttribute("transform",transformAt(tr,tr.key==="vote"?.47:tr.key==="append"?.38:.62,tr.reverse));
        tr.order=scene.cues?flows.indexOf((tr.reverse?"-":"")+tr.key):-1;
        tr.g.classList.toggle("fj-sequenced",tr.order>=0);
        tr.g.classList.remove("fj-current");
        tr.badge.setAttribute("visibility",tr.order>=0?"visible":"hidden");
        if(tr.order>=0){
          const point=tr.path.getPointAtLength(tr.length*(tr.key==="prepare"?.72:.29));
          tr.badge.setAttribute("transform",`translate(${point.x} ${point.y})`);
          tr.badge.querySelector("text").textContent=String(tr.order+1);
          tr.badge.querySelector("title").textContent=scene.cues[tr.order];
        }
      }
      for(const note of svg.querySelectorAll("[data-flow-note]")){
        const alice=note.dataset.flowNote==="alice";
        const flowNotes={
          subscribe:layout===small?"my_route":alice?"my_route · Alice":"my_route · Karim",
          "initial-snapshot":alice?"[COLIS-001]":"[]",
          deliver:alice?"[]":"[COLIS-001]"
        };
        note.textContent=flowNotes[scene.id]||"";
      }
      paintPackets();
    }
    function frame(now) {
      raf=0;
      if(!playing||media.matches||dead||document.hidden||!steps[step].flows.length) return;
      const duration=steps[step].cues?steps[step].cues.length*1200:2100;
      if(last) phase=(phase+Math.min(now-last,100)*speed/duration)%1;
      last=now; paintPackets(); raf=window.requestAnimationFrame(frame);
    }
    function sync() {
      if(raf) window.cancelAnimationFrame(raf);
      raf=0; last=0;
      if(playing&&!media.matches&&!dead&&!document.hidden&&steps[step].flows.length) raf=window.requestAnimationFrame(frame);
    }
    function show(index,run=playing) {
      if(dead||!Number.isFinite(Number(index))) return;
      const next=Math.max(0,Math.min(steps.length-1,Math.trunc(Number(index))));
      if(next!==step) phase=0;
      step=next; playing=Boolean(run); render(); sync();
    }
    function motionChange() { paintPackets(); sync(); }
    build();
    const observer=typeof ResizeObserver==="function"?new ResizeObserver(build):null;
    if(observer) observer.observe(element); else window.addEventListener("resize",build);
    if(media.addEventListener) media.addEventListener("change",motionChange); else media.addListener(motionChange);
    document.addEventListener("visibilitychange",sync);
    return {show,nodeStep(name,index=step){return nodeStep(name,index);},setPlaying(run){show(step,run);},setSpeed(value){if(Number.isFinite(value)&&value>0) speed=value;},
      destroy(){dead=true;sync();observer?.disconnect();window.removeEventListener("resize",build);
        document.removeEventListener("visibilitychange",sync);
        if(media.removeEventListener) media.removeEventListener("change",motionChange); else media.removeListener(motionChange);
        if(svg?.parentNode===element) svg.remove();}
    };
  }
  window.FlowerJourney={steps,mount,nodeStep};
})();
