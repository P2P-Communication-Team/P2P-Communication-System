#include <cassert>
#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <iostream>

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

int main() {
	Replica replica;
	assert(replica.apply({1, "document", "first version"}));
	assert(replica.values().size() == 1u);
	assert(replica.values().at("document") == "first version");
	assert(replica.apply({2, "document", "second version"}));
	assert(replica.values().size() == 1u);
	assert(replica.values().at("document") == "second version");

	Replica idempotent;
	const Operation operation{7, "document", "replicated value"};
	assert(idempotent.apply(operation));
	assert(!idempotent.apply(operation));
	assert(idempotent.values().size() == 1u);
	assert(idempotent.values().at("document") == "replicated value");

	Replica keys;
	assert(keys.apply({1, "alpha", "one"}));
	assert(keys.apply({2, "beta", "two"}));
	assert(keys.values().size() == 2u);
	assert(keys.values().at("alpha") == "one");
	assert(keys.values().at("beta") == "two");
	std::cout << "replication idempotency tests: 4 passed\n";
}
