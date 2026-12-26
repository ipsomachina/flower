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
    status.textContent = "Parcel assigned to " + driver + ".";
  } catch {
    status.textContent = "Couldn’t assign the parcel. Check your connection.";
  } finally {
    button.disabled = false;
  }
});
