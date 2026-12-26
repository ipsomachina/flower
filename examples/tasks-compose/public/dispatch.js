const form = document.querySelector("form");
const status = document.querySelector('[role="status"]');
form.addEventListener("submit", async event => {
  event.preventDefault();
  const driver = form.querySelector("select").value;
  const button = form.querySelector("button");
  button.disabled = true;
  try {
    const response = await fetch("/demo/assign/" + driver, {
      method: "POST", headers: { "Content-Type": "application/json" }, body: "{}",
    });
    if (!response.ok || !(await response.json()).ok) throw new Error();
    status.textContent = "Colis affecté à " + driver + ".";
  } catch {
    status.textContent = "Affectation impossible. Vérifiez la connexion.";
  } finally {
    button.disabled = false;
  }
});
