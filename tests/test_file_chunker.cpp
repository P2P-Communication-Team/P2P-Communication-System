#include "storage/chunk_location_map.hpp"
#include "storage/file_chunker.hpp"
#include <algorithm>
#include <cassert>

int main() {
    p2p::storage::ChunkLocationMap map;

    p2p::storage::Sha256Hash file_id{};
    p2p::storage::Sha256Hash other_file_id{};
    file_id[0] = 1;
    other_file_id[0] = 2;
    uint32_t chunk_index = 0;
    p2p::storage::PeerID peer_id = 1;

    // Adding and removing a replica updates the count.
    map.add_replica(file_id, chunk_index, peer_id);
    assert(map.replica_count(file_id, chunk_index) == 1);
    map.remove_replica(file_id, chunk_index, peer_id);
    assert(map.replica_count(file_id, chunk_index) == 0);

    // Removing a replica that is not present leaves the count unchanged.
    map.remove_replica(file_id, chunk_index, peer_id);
    assert(map.replica_count(file_id, chunk_index) == 0);

    // A chunk with a replica is reported as under-replicated.
    map.add_replica(file_id, chunk_index, peer_id);
    auto under_replicated = map.get_under_replicated_chunks(file_id);
    assert(std::find(under_replicated.begin(), under_replicated.end(), chunk_index) !=
           under_replicated.end());

    // Peer removal affects all of that peer's chunks and files, but not other peers.
    const uint32_t other_chunk_index = 1;
    const p2p::storage::PeerID other_peer_id = 2;
    map.add_replica(file_id, other_chunk_index, other_peer_id);
    map.add_replica(other_file_id, chunk_index, peer_id);
    map.remove_peer_from_all(peer_id);
    assert(map.replica_count(file_id, chunk_index) == 0);
    assert(map.replica_count(other_file_id, chunk_index) == 0);
    assert(map.replica_count(file_id, other_chunk_index) == 1);

    map.remove_peer_from_all(other_peer_id);
    assert(map.replica_count(file_id, other_chunk_index) == 0);

    return 0;
}
