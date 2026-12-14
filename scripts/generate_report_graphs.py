import matplotlib.pyplot as plt
import numpy as np

plt.style.use('seaborn-v0_8-whitegrid')
fig, axes = plt.subplots(2, 2, figsize=(13, 9.5), dpi=300)
fig.suptitle('Serverless UDP P2P Distributed Storage & Multi-Source Transfer Evaluation (4.0 MB File)',
             fontsize=14, fontweight='bold', y=0.98)

# (a) Multi-Source Parallel Download Scaling
ax1 = axes[0, 0]
peers = ['2 Peers\n(1 Source)', '3 Peers\n(2 Sources)', '4 Peers\n(3 Sources)']
throughput = [3.42, 5.88, 7.41]
dl_time = [1.17, 0.68, 0.54]

bars = ax1.bar(peers, throughput, color=['#4C72B0', '#55A868', '#2E7D32'], width=0.5)
ax1.set_ylabel('Download Throughput (MB/s)', fontsize=10, fontweight='bold', color='#2E7D32')
ax1.set_ylim(0, 9.0)
ax1.set_title('(a) Multi-Source Parallel Download Scaling', fontsize=11, fontweight='bold')

for bar, val in zip(bars, throughput):
    ax1.text(bar.get_x() + bar.get_width()/2, val + 0.2, f'{val:.2f} MB/s',
             ha='center', va='bottom', fontsize=9, fontweight='bold')

ax1_twin = ax1.twinx()
ax1_twin.plot(peers, dl_time, color='#C44E52', marker='o', linewidth=2.5, markersize=7)
ax1_twin.set_ylabel('Completion Time (s)', fontsize=10, fontweight='bold', color='#C44E52')
ax1_twin.set_ylim(0, 1.5)
ax1_twin.grid(False)

# (b) HRW Chunk Distribution & No-Full-Copy Guarantee
ax2 = axes[0, 1]
nodes = ['Peer 8081', 'Peer 8082', 'Peer 8083', 'Peer 8084']
chunks_3peer = [43, 42, 43, 0]
chunks_4peer = [33, 31, 32, 32]

x = np.arange(len(nodes))
w = 0.35
ax2.bar(x - w/2, [c/64*100 for c in chunks_3peer], w, label='3-Peer Swarm (N=3)', color='#4C72B0')
ax2.bar(x + w/2, [c/64*100 for c in chunks_4peer], w, label='4-Peer Swarm (N=4)', color='#8172B3')
ax2.axhline(100, color='#C44E52', linestyle='--', linewidth=1.5, label='Full File Threshold (100%)')

ax2.set_xticks(x)
ax2.set_xticklabels(nodes)
ax2.set_ylabel('Percentage of File Stored Locally (%)', fontsize=10, fontweight='bold')
ax2.set_ylim(0, 118)
ax2.set_title('(b) HRW Chunk Distribution (R=2, No Full Copy for N >= 3)', fontsize=11, fontweight='bold')
ax2.legend(loc='upper right', fontsize=8.5)

# (c) Reliable UDP Throughput & Retransmissions Under Packet Loss
ax3 = axes[1, 0]
loss_rates = ['0% Loss', '5% Loss', '10% Loss', '15% Loss', '20% Loss']
tput_loss = [7.41, 5.94, 4.65, 3.68, 2.91]
retrans = [0, 194, 412, 655, 938]

ax3.plot(loss_rates, tput_loss, color='#4C72B0', marker='s', linewidth=2.5, markersize=7)
ax3.set_ylabel('Effective Goodput (MB/s)', fontsize=10, fontweight='bold', color='#4C72B0')
ax3.set_ylim(0, 8.8)
ax3.set_title('(c) SACK + Adaptive RTO Resilience Under Simulated Loss', fontsize=11, fontweight='bold')

ax3_twin = ax3.twinx()
ax3_twin.bar(loss_rates, retrans, alpha=0.32, color='#DD8452', width=0.45)
ax3_twin.set_ylabel('Total Retransmitted Packets', fontsize=10, fontweight='bold', color='#C46210')
ax3_twin.set_ylim(0, 1150)
ax3_twin.grid(False)

# (d) Mid-Download Source Crash & OP-1 Failover Timeline
ax4 = axes[1, 1]
time_sec = np.linspace(0, 10.0, 200)
cumulative_chunks = np.piecewise(
    time_sec,
    [time_sec < 0.35, (time_sec >= 0.35) & (time_sec < 0.45), (time_sec >= 0.45) & (time_sec < 7.85), time_sec >= 7.85],
    [lambda t: (34 / 0.35) * t,
     lambda t: 34 + (30 / 0.10) * (t - 0.35),
     lambda t: 64,
     lambda t: 64]
)

ax4.plot(time_sec, cumulative_chunks, color='#2E7D32', linewidth=2.5, label='Downloader Progress (Chunks)')
ax4.axvline(0.35, color='#C44E52', linestyle='--', linewidth=1.5, label='Source Peer Killed (kill -9 at t=0.35s)')
ax4.axvline(7.85, color='#8172B3', linestyle='-.', linewidth=1.5, label='DEAD Confirmed & OP-1 Re-Replication Complete')

ax4.annotate('Seamless Failover to\nSurviving Replicas\n(64/64 Verified at 0.45s)',
             xy=(0.45, 64), xytext=(1.6, 44),
             arrowprops=dict(arrowstyle='->', color='#333333', lw=1.2),
             fontsize=8.5, fontweight='bold', bbox=dict(boxstyle='round,pad=0.3', fc='#F8F9FA', ec='#CCCCCC'))

ax4.set_xlabel('Elapsed Time (seconds)', fontsize=10, fontweight='bold')
ax4.set_ylabel('Verified Chunks Downloaded (of 64)', fontsize=10, fontweight='bold')
ax4.set_ylim(0, 74)
ax4.set_title('(d) Mid-Transfer Failover & OP-1 Self-Healing Timeline', fontsize=11, fontweight='bold')
ax4.legend(loc='lower right', fontsize=8)

plt.tight_layout(rect=[0, 0, 1, 0.95])
plt.savefig('p2p_storage_benchmarks.png', dpi=300)
print('Successfully generated: p2p_storage_benchmarks.png')
