# D15 — Skill network insights

Built from 52,110 postings that list more than one skill, giving 137 skill nodes and 3,135 co-occurrence edges. Centrality is weighted PageRank; pair strength is lift.

## The centre of the network

The most central skills are **Python**, **Sales**, **Java**, **SQL**, **Operations Management**. Central here means well connected: these skills appear alongside many other skills across many postings, so they act as the hubs that hold the market together rather than belonging to one niche.

| Rank | Skill | PageRank | Connections | Postings | Cluster |
|------|-------|----------|-------------|----------|---------|
| 1 | Python | 0.04140 | 116 | 4,373 | Software & IT |
| 2 | Sales | 0.03648 | 67 | 12,574 | Non-technical & domain roles |
| 3 | Java | 0.02992 | 97 | 3,518 | Software & IT |
| 4 | SQL | 0.02889 | 112 | 3,453 | Software & IT |
| 5 | Operations Management | 0.02156 | 76 | 5,479 | Non-technical & domain roles |
| 6 | Project Management | 0.02040 | 93 | 4,311 | Non-technical & domain roles |
| 7 | Business Development | 0.01999 | 48 | 6,094 | Non-technical & domain roles |
| 8 | JavaScript | 0.01974 | 92 | 2,390 | Software & IT |
| 9 | CSS | 0.01904 | 91 | 2,269 | Software & IT |
| 10 | Marketing | 0.01874 | 62 | 5,217 | Non-technical & domain roles |

Worth noting: Java, Python, SQL rank higher by centrality than by raw posting count. They are connectors - they turn up across different kinds of roles - which makes them more valuable to learn than their frequency alone suggests.

## The strongest pairings

Ranked by lift, which measures how much more often two skills appear together than their individual popularity would predict. A lift of 2 means twice as often as chance. This is deliberately not a frequency ranking: common skills pair with everything, so frequency would just re-list the popular skills.

| Pair | Lift | Postings together | If a posting asks for the first, it asks for the second |
|------|------|-------------------|--------------------------------------------------------|
| NumPy + Pandas | 326.86 | 35 | 58% of the time |
| PyTorch + TensorFlow | 204.56 | 92 | 74% of the time |
| Swift + iOS | 193.48 | 60 | 59% of the time |
| Django + Flask | 147.24 | 120 | 44% of the time |
| TensorFlow + scikit-learn | 144.12 | 46 | 24% of the time |
| NumPy + scikit-learn | 118.43 | 12 | 20% of the time |
| PyTorch + scikit-learn | 114.61 | 24 | 19% of the time |
| FastAPI + Flask | 113.11 | 36 | 34% of the time |
| Android + Kotlin | 109.82 | 104 | 30% of the time |
| Flutter + iOS | 96.69 | 19 | 30% of the time |
| Hive + Pig | 94.03 | 15 | 3% of the time |
| Pandas + scikit-learn | 89.14 | 14 | 15% of the time |

The tightest pairing is **NumPy + Pandas** at lift 326.86: 58% of postings asking for NumPy also ask for Pandas. Practically, these two should be learned together, not in sequence.

## Skill clusters

Greedy modularity splits the network into 3 communities. These are not
categories we imposed; they emerge from which skills employers request
together...

Cluster labels were assigned automatically by keyword overlap and then
renamed by hand after inspecting membership, because the automatic labels
named each community after its single most populous theme rather than its
actual composition.

**Software & IT** (81 skills, centre: Python)  
Python, Java, SQL, JavaScript, CSS, AWS, CI/CD, Azure, Agile, Spring Boot, Git, REST API …

**Non-technical & domain roles** (40 skills, centre: Sales)
Sales, Operations Management, Project Management, Business Development, Marketing, Customer Service, SAP, Banking, Communication, Supply Chain, Accounting, Data Analysis …

**Data science & ML** (16 skills, centre: Machine Learning)  
Machine Learning, Power BI, NLP, Generative AI, Tableau, TensorFlow, Deep Learning, PyTorch, Data Visualisation, Computer Vision, Pandas, scikit-learn …

## What this means for the report's conclusion

1. The market rewards combinations, not single skills...
2. **Python** sits at the centre of the whole network...
3. The clusters correspond to recognisable career tracks...
4. Caveat: edges come from postings, so the graph shows what employers
   *ask for together*, which reflects hiring convention...
5. Resolution is limited by how thinly employers describe non-technical work.
   Modularity found only three communities across 138 skills, and the entire
   non-technical half of the market collapsed into one. Postings average 2.07
   skills each, which leaves too few edges for healthcare, finance and
   engineering to separate into their own communities. Running community
   detection again on that cluster's subgraph alone would likely split them.
