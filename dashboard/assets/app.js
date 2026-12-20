// Live clock, "R" refresh shortcut, and subtle 3D pointer tilt.
(function () {
  document.addEventListener("keydown", function (e) {
    var tag = (e.target.tagName || "").toLowerCase();
    if (e.key === "r" && !e.ctrlKey && !e.metaKey && !e.altKey && tag !== "input" && tag !== "textarea") {
      var btn = document.getElementById("refresh");
      if (btn) btn.click();
    }
  });

  if (window.matchMedia && window.matchMedia("(pointer: fine)").matches) {
    document.addEventListener("mousemove", function (e) {
      var card = e.target.closest(".tilt-3d");
      if (!card) return;
      var r = card.getBoundingClientRect();
      var px = (e.clientX - r.left) / r.width - 0.5;
      var py = (e.clientY - r.top) / r.height - 0.5;
      card.style.transform =
        "perspective(900px) rotateX(" + (-py * 4).toFixed(2) + "deg) rotateY(" + (px * 5).toFixed(2) + "deg)";
    });
    document.addEventListener("mouseout", function (e) {
      var card = e.target.closest(".tilt-3d");
      if (card && (!e.relatedTarget || !card.contains(e.relatedTarget))) {
        card.style.transform = "";
      }
    });
  }

  function tick() {
    var el = document.getElementById("clock");
    if (el) {
      el.textContent = new Date().toLocaleString([], {
        day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit"
      });
    }
  }
  setInterval(tick, 1000);
  tick();
})();