/* quiz.js — reusable quiz widget for the m2_bigdata teach workspace.
 *
 * Usage (in a lesson):
 *   <div class="quiz" data-quiz='[
 *     {"q":"...","options":["a","b","c","d"],"correct":2,"why":"..."}
 *   ]'></div>
 *   <script src="../assets/quiz.js"></script>
 *
 * Rules enforced by design:
 *   - all options in a question have equal length (author's responsibility;
 *     the widget renders them identically: same markup, no bold/italics/colour
 *     applied to any option before answering)
 *   - correct-answer position varies across questions (author's responsibility)
 *   - immediate feedback after a click, one attempt per question
 */
(function () {
  "use strict";

  function el(tag, cls, text) {
    var n = document.createElement(tag);
    if (cls) n.className = cls;
    if (text != null) n.textContent = text;
    return n;
  }

  function renderQuiz(root, questions) {
    questions.forEach(function (item, qi) {
      var qBlock = el("div", "qblock");

      qBlock.appendChild(el("p", "q", (qi + 1) + ". " + item.q));

      var opts = el("div", "options");
      var feedback = el("p", "feedback", "");
      var answered = false;

      item.options.forEach(function (label, oi) {
        var btn = el("button", "opt", label);
        btn.type = "button";
        btn.addEventListener("click", function () {
          if (answered) return;
          answered = true;
          var right = oi === item.correct;
          btn.classList.add(right ? "correct" : "incorrect");
          if (!right) {
            // reveal the right one so the learner sees the answer
            var all = opts.querySelectorAll("button.opt");
            if (all[item.correct]) all[item.correct].classList.add("correct");
          }
          Array.prototype.forEach.call(opts.querySelectorAll("button.opt"), function (b) {
            b.disabled = true;
          });
          feedback.textContent = (right ? "✓ Correct. " : "✗ Not quite. ") + (item.why || "");
          feedback.classList.add(right ? "ok" : "ko");
          if (!right) feedback.classList.add("ko");
        });
        opts.appendChild(btn);
      });

      qBlock.appendChild(opts);
      qBlock.appendChild(feedback);
      root.appendChild(qBlock);
    });
  }

  function init() {
    document.querySelectorAll("[data-quiz]").forEach(function (root) {
      if (root.dataset.quizDone === "1") return;
      root.dataset.quizDone = "1";
      try {
        var questions = JSON.parse(root.getAttribute("data-quiz"));
        renderQuiz(root, questions);
      } catch (e) {
        root.appendChild(el("p", "feedback ko", "Quiz could not be loaded: " + e.message));
      }
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
