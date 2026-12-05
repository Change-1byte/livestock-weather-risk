"""Plots from small aggregated tables only, never raw station-day records."""
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np


def make_analytics_figures(annual, seasonal, coverage, states, output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    states = list(states)
    metrics = [('heat', 'Extreme heat'), ('cold', 'Extreme cold'), ('rain', 'Heavy precipitation')]
    # One panel per hazard: independent scale and explicit percentages.
    fig, axes = plt.subplots(1, 3, figsize=(12, 4), layout='constrained')
    for ax, (m, title) in zip(axes, metrics):
        for state in states:
            s = annual[annual.state == state].sort_values('year')
            if not s.empty:
                # Insert missing years to avoid drawing lines across gaps.
                s = s.set_index('year').reindex(range(int(s.year.min()), int(s.year.max()) + 1))
                ax.plot(s.index, s[f'{m}_rate'] * 100, marker='o', label=state)
        ax.set(title=title, xlabel='Year', ylabel='Observed-day event rate (%)')
        ax.xaxis.get_major_locator().set_params(integer=True)
        ax.set_ylim(bottom=0)
        ax.grid(alpha=.2)
    axes[0].legend()
    fig.suptitle('Annual weather exposure (eligible station-year means)')
    fig.savefig(output / 'annual_exposure.png', dpi=160)
    plt.close(fig)
    fig, axes = plt.subplots(1, 3, figsize=(12, 4), layout='constrained')
    seasons = ['DJF', 'MAM', 'JJA', 'SON']
    for ax, (m, title) in zip(axes, metrics):
        data = seasonal.pivot(index='state', columns='season', values=f'{m}_rate').reindex(index=states, columns=seasons) * 100
        arr = data.to_numpy(dtype=float)
        img = ax.imshow(np.ma.masked_invalid(arr), aspect='auto', vmin=0, cmap='YlOrBr')
        ax.set_xticks(range(4), seasons)
        ax.set_yticks(range(len(states)), states)
        ax.set_title(title)
        for i in range(len(states)):
            for j in range(4):
                v = arr[i, j]
                ax.text(j, i, f'{v:.2f}' if np.isfinite(v) else 'NA', ha='center', va='center', color='black', fontsize=8, bbox={'facecolor':'white','alpha':.65,'edgecolor':'none','pad':1})
        fig.colorbar(img, ax=ax, label='%')
    fig.suptitle('Seasonal exposure (eligible station-year-season means)')
    fig.savefig(output / 'seasonal_exposure.png', dpi=160)
    plt.close(fig)
    latest = coverage[coverage.year == coverage.year.max()].set_index('state').reindex(states)
    fig, ax = plt.subplots(figsize=(9, 4), layout='constrained')
    x = np.arange(len(states))
    for i, (m, title) in enumerate(metrics):
        ax.bar(x + (i-1)*.25, latest[f'{m}_eligible_among_reporting_pct'], width=.24, label=title)
    ax.set(xticks=x, xticklabels=states, ylabel='Eligible among reporting stations (%)', ylim=(0, 100), title=f'Station eligibility, {int(coverage.year.max())}')
    ax.legend()
    fig.savefig(output / 'station_eligibility.png', dpi=160)
    plt.close(fig)
