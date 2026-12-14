"""E4: median time per (impl, workers) -> speedup = T(1)/T(N), efficiency = speedup/N -> docs/speedup.png"""
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

df = pd.read_csv("benchmarks/results.csv")
med = df.groupby(["impl", "workers"])["seconds"].median().reset_index()
t1 = med[med.workers == 1].set_index("impl")["seconds"]
med["speedup"] = med.apply(lambda r: t1[r.impl] / r.seconds, axis=1)
med["efficiency"] = med["speedup"] / med["workers"]
med.round(3).to_csv("benchmarks/summary.csv", index=False)
print(med.round(3).to_string(index=False))

plt.figure(figsize=(6, 4))
workers = sorted(med.workers.unique())
colors = {"mpi": "#d98a0b", "ray": "#7a63f0", "spark": "#e8602c"}
for impl in ("mpi", "ray", "spark"):
    d = med[med.impl == impl]
    plt.plot(d.workers, d.speedup, marker="o", label=impl, color=colors[impl], linewidth=2)
plt.plot(workers, workers, "k--", label="ideal")
plt.xticks(workers); plt.xlabel("workers (containers)"); plt.ylabel("speedup = T(1) / T(N)")
plt.title("Sentiment analysis speedup"); plt.legend(); plt.grid(alpha=0.3)
plt.tight_layout(); plt.savefig("docs/speedup.png", dpi=150)
print("saved docs/speedup.png")
