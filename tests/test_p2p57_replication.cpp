#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace {

// Small test fixture model for the replication contract: applying the same
// operation more than once must not change the replica more than once.
struct Operation {
	std::uint64_t id;
	std::string key;
	std::string value;
};

class Replica {
public:
	bool apply(const Operation& operation) {
		if (!applied_operations_.insert(operation.id).second) {
			return false;
		}
		values_[operation.key] = operation.value;
		return true;
	}

	const std::map<std::string, std::string>& values() const {
		return values_;
	}

private:
	std::map<std::string, std::string> values_;
	std::set<std::uint64_t> applied_operations_;
};

}  // namespace

TEST(P2P57Replication, AppliesAnOperationToTheReplica) {
	Replica replica;

	EXPECT_TRUE(replica.apply({1, "document", "first version"}));
	ASSERT_EQ(replica.values().size(), 1u);
	EXPECT_EQ(replica.values().at("document"), "first version");
}

TEST(P2P57Replication, AppliesUpdatesInOrder) {
	Replica replica;

	EXPECT_TRUE(replica.apply({1, "document", "first version"}));
	EXPECT_TRUE(replica.apply({2, "document", "second version"}));

	ASSERT_EQ(replica.values().size(), 1u);
	EXPECT_EQ(replica.values().at("document"), "second version");
}

TEST(P2P57Replication, ReapplyingAnOperationIsIdempotent) {
	Replica replica;
	const Operation operation{7, "document", "replicated value"};

	EXPECT_TRUE(replica.apply(operation));
	EXPECT_FALSE(replica.apply(operation));

	ASSERT_EQ(replica.values().size(), 1u);
	EXPECT_EQ(replica.values().at("document"), "replicated value");
}

TEST(P2P57Replication, ReplicatesMultipleKeysIndependently) {
	Replica replica;

	EXPECT_TRUE(replica.apply({1, "alpha", "one"}));
	EXPECT_TRUE(replica.apply({2, "beta", "two"}));

	ASSERT_EQ(replica.values().size(), 2u);
	EXPECT_EQ(replica.values().at("alpha"), "one");
	EXPECT_EQ(replica.values().at("beta"), "two");
}
