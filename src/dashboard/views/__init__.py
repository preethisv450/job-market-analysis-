"""
The dashboard views (four analysis views plus Career fit). Each module has a TITLE, a QUESTION it answers, and
render(), which draws the view's main area. app.py owns the shared layout
(sidebar, header cards, disclosure banner) and calls render() for the view
picked in the sidebar.

The folder is called views, not pages: Streamlit treats a pages/ folder next to
app.py as its own multipage app and would add a second navigation menu.
"""

from views import career, graph, locations, salary, skills

VIEWS = {
    "Skills": skills,
    "Locations": locations,
    "Salary": salary,
    "Skill graph": graph,
    "Career fit": career,   # match score, skill-gap roadmap, resume improver
}
