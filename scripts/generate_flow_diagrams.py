import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

def draw_box(ax, x, y, w, h, text, bg='#EBF3FA', ec='#2B5B84', lw=1.6, fontsize=8.8, bold=False, style='round,pad=0.02'):
    box = FancyBboxPatch((x - w/2, y - h/2), w, h, boxstyle=style,
                         facecolor=bg, edgecolor=ec, linewidth=lw, zorder=2)
    ax.add_patch(box)
    ax.text(x, y, text, ha='center', va='center', fontsize=fontsize,
            fontweight='bold' if bold else 'normal', color='#1A1A1A', zorder=3)

def draw_arrow(ax, x1, y1, x2, y2, label='', lx_off=0.02, ly_off=0.0, color='#333333', rad=0.0):
    ax.annotate('', xy=(x2, y2), xytext=(x1, y1),
                arrowprops=dict(arrowstyle='->', color=color, lw=1.5,
                                connectionstyle=f'arc3,rad={rad}'), zorder=1)
    if label:
        mx, my = (x1 + x2) / 2 + lx_off, (y1 + y2) / 2 + ly_off
        ax.text(mx, my, label, ha='center', va='center', fontsize=8,
                fontweight='bold', color=color,
                bbox=dict(boxstyle='round,pad=0.15', fc='white', ec='none', alpha=0.85), zorder=4)

# ==============================================================================
# FIGURE 1: Distributed File Publish & HRW Chunk Placement (OP-1)
# ==============================================================================
fig1, ax1 = plt.subplots(figsize=(10, 12), dpi=300)
ax1.set_xlim(0, 1)
ax1.set_ylim(0, 1)
ax1.axis('off')
ax1.set_title('Figure 1: Distributed File Publish & Deterministic HRW Replication Flow (OP-1)',
              fontsize=13, fontweight='bold', pad=12)

draw_box(ax1, 0.50, 0.94, 0.44, 0.045, 'CLI: /publish <filepath>', bg='#D5E8D4', ec='#2E7D32', bold=True)
draw_arrow(ax1, 0.50, 0.915, 0.50, 0.875)

draw_box(ax1, 0.50, 0.84, 0.68, 0.055, 'Split File into 64 KB Chunks (0 .. M-1)\nCompute Whole-File SHA-256 (file_id) & Per-Chunk SHA-256')
draw_arrow(ax1, 0.50, 0.81, 0.50, 0.77)

draw_box(ax1, 0.50, 0.735, 0.62, 0.05, 'Query MembershipMap for ALIVE Peers (Count = N)\nCompute HRW Score W(peer, file_id, c) -> Top R = min(2, N) Owners')
draw_arrow(ax1, 0.50, 0.708, 0.50, 0.665)

draw_box(ax1, 0.50, 0.63, 0.46, 0.05, 'Decision: Is Self in Top R HRW Owners?', bg='#FFF2CC', ec='#D6B656', bold=True)

# Left Branch: Self is Owner
draw_arrow(ax1, 0.35, 0.605, 0.25, 0.545, label='Yes', lx_off=-0.04)
draw_box(ax1, 0.25, 0.505, 0.38, 0.06, 'Retain Chunk c in Local Storage\nRecord CHUNK_HAVE(file_id, c, self)')

# Right Branch: Remote Owner
draw_arrow(ax1, 0.65, 0.605, 0.75, 0.545, label='No / Other Replicas', lx_off=0.07)
draw_box(ax1, 0.75, 0.505, 0.40, 0.06, 'Send CHUNK_PUSH(file_id, c, sha256, data)\nover Dedicated StreamID >= 2')

draw_arrow(ax1, 0.75, 0.473, 0.75, 0.425)
draw_box(ax1, 0.75, 0.385, 0.40, 0.06, 'Target Owner Verifies Chunk SHA-256\nWrites to Disk & Replies CHUNK_STORE_ACK')

# Merge to ACK Check
draw_arrow(ax1, 0.25, 0.473, 0.38, 0.295, rad=0.15)
draw_arrow(ax1, 0.75, 0.353, 0.62, 0.295, rad=-0.15)

draw_box(ax1, 0.50, 0.275, 0.48, 0.05, 'All R Replicas Confirmed via CHUNK_STORE_ACK?', bg='#FFF2CC', ec='#D6B656', bold=True)
draw_arrow(ax1, 0.74, 0.275, 0.95, 0.505, label='No (Retry)', lx_off=0.03, color='#C44E52', rad=-0.35)
draw_arrow(ax1, 0.50, 0.248, 0.50, 0.205, label='Yes', lx_off=0.03)

draw_box(ax1, 0.50, 0.17, 0.68, 0.055, 'If N >= 3 and Self Not Owner: Evict Surplus Local Copy\n(Enforces No Single Peer Holds 100% of File)', bg='#F8CECC', ec='#B85450')
draw_arrow(ax1, 0.50, 0.14, 0.50, 0.10)

draw_box(ax1, 0.50, 0.07, 0.64, 0.045, 'Broadcast FILE_ANNOUNCE Manifest -> Publish Complete (R >= 2)', bg='#D5E8D4', ec='#2E7D32', bold=True)

plt.tight_layout()
plt.savefig('flow_publish_hrw.png', dpi=300)
plt.close(fig1)

# ==============================================================================
# FIGURE 2: Multi-Source Parallel Download & Fault-Tolerant Failover (OP-6)
# ==============================================================================
fig2, ax2 = plt.subplots(figsize=(10.5, 12.5), dpi=300)
ax2.set_xlim(0, 1)
ax2.set_ylim(0, 1)
ax2.axis('off')
ax2.set_title('Figure 2: Multi-Source Parallel Download, Failover & Self-Healing Flow (OP-6)',
              fontsize=13, fontweight='bold', pad=12)

draw_box(ax2, 0.42, 0.945, 0.42, 0.042, 'CLI: /get <file_or_id>', bg='#D5E8D4', ec='#2E7D32', bold=True)
draw_arrow(ax2, 0.42, 0.922, 0.42, 0.885)

draw_box(ax2, 0.42, 0.85, 0.62, 0.052, 'Lookup Manifest & Live Holders in Catalog\nSort Missing Chunks by Rarest-First (Lowest Holder Count)')
draw_arrow(ax2, 0.42, 0.822, 0.42, 0.785)

draw_box(ax2, 0.42, 0.75, 0.62, 0.052, 'Spawn Per-Source Worker Threads (1 per ALIVE Holder)\nAtomically Claim Unassigned Rarest Chunk c (chunk_in_flight[c])')
draw_arrow(ax2, 0.42, 0.722, 0.42, 0.682)

draw_box(ax2, 0.42, 0.648, 0.56, 0.048, 'Send CHUNK_REQ(file_id, c) on Dedicated StreamID >= 2')
draw_arrow(ax2, 0.42, 0.622, 0.42, 0.58)

draw_box(ax2, 0.42, 0.545, 0.50, 0.05, 'CHUNK_DATA Arrived Before Source DEAD / Timeout?', bg='#FFF2CC', ec='#D6B656', bold=True)

# Failover Branch (Left)
draw_arrow(ax2, 0.22, 0.52, 0.16, 0.455, label='No (Crash/Timeout)', lx_off=-0.06, color='#C44E52')
draw_box(ax2, 0.18, 0.405, 0.30, 0.075, 'Failover Recovery:\nClear chunk_in_flight[c]\nDrop Dead Peer & Re-Queue c\nto Surviving Replica Worker', bg='#F8CECC', ec='#B85450')
draw_arrow(ax2, 0.05, 0.44, 0.14, 0.75, label='Re-Assign', lx_off=-0.02, color='#C44E52', rad=-0.35)

# Success Branch (Center-Right)
draw_arrow(ax2, 0.52, 0.518, 0.56, 0.455, label='Yes', lx_off=0.03)
draw_box(ax2, 0.56, 0.415, 0.40, 0.055, 'Verify Per-Chunk SHA-256 Digest\nWrite Valid 64 KB Chunk at Offset (c * 64 KB)')
draw_arrow(ax2, 0.56, 0.385, 0.56, 0.34)

draw_box(ax2, 0.56, 0.305, 0.46, 0.048, 'All M Chunks Downloaded & Verified?', bg='#FFF2CC', ec='#D6B656', bold=True)
draw_arrow(ax2, 0.79, 0.305, 0.73, 0.75, label='No (Next Chunk)', lx_off=0.06, rad=-0.35)
draw_arrow(ax2, 0.56, 0.278, 0.56, 0.232, label='Yes', lx_off=0.03)

draw_box(ax2, 0.56, 0.195, 0.52, 0.052, 'Reassemble Complete File\nVerify Whole-File SHA-256 == file_id')
draw_arrow(ax2, 0.56, 0.166, 0.56, 0.125)

draw_box(ax2, 0.56, 0.09, 0.50, 0.045, 'Download Verified & Saved to Disk', bg='#D5E8D4', ec='#2E7D32', bold=True)

# Background Self-Healing Box (Bottom Left)
draw_box(ax2, 0.16, 0.16, 0.28, 0.17, 'Background OP-1 Self-Healing:\n\n1. Peer Crash Detected\n   (SUSPECT 3.5s -> DEAD 7.5s)\n2. Scan Chunks with Replicas < 2\n3. Surviving HRW Owner Pushes\n   CHUNK_PUSH to Next HRW Peer\n4. R >= 2 Redundancy Restored',
         bg='#EDE7F6', ec='#5E35B1', fontsize=7.8, style='round,pad=0.015')

plt.tight_layout()
plt.savefig('flow_download_failover.png', dpi=300)
plt.close(fig2)

print('Generated: flow_publish_hrw.png and flow_download_failover.png')
