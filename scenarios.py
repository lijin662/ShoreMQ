"""Synthetic learning events. Run once in a fresh runtime directory."""
import time
from shoremq import Client

c = Client()
review = "review.due.v1"
essay = "essay.submitted.v1"
c.subscribe(review, "practice")
# In production the learning service computes the next local midnight.
c.publish(review, "attempt-42", {"question_ref": "q42"}, int(time.time()*1000)+300)
for group in ("grading", "analytics"):
    c.subscribe(essay, group)
c.publish(essay, "submission-7-v1", {"submission_ref": "demo-7", "rubric": 1})
c.finish(c.get(essay, "analytics"))
for i in range(3):
    task = c.get(essay, "grading")
    c.finish(task, "EXTEND", 60000)
    c.finish(task, "FAIL", 50 * 2**i)
    time.sleep(.06 * 2**i)
print("failed grading", c.stats(essay, "grading"), "analytics", c.stats(essay, "analytics"))
mid, = c.call("DEAD", essay, "grading")
c.call("REPLAY", essay, "grading", mid)
c.finish(c.get(essay, "grading"))
task = c.get(review, "practice")
print("review due", task.data)
c.finish(task)
print("recovered", c.stats(essay, "grading"))
