#ifndef __REDIS_HPP__
#define __REDIS_HPP__

#include <string>
#include <vector>


#include <tbb/concurrent_vector.h>
#include <tbb/concurrent_queue.h>
#include <thread>

#include <boost/property_tree/ini_parser.hpp>
namespace pt = boost::property_tree;

#include <nats/nats.h>

#include "typedef.hpp"
#if 0
#endif

typedef tbb::concurrent_vector<string_t> vector_t;

class NatsPub{
private:
	std::string url;
	std::string prefix;
	
	natsConnection *connection;
	natsStatistics *statistics;
	natsOptions *options;
	
	std::thread *thread;
	bool isRunning;
	//typedef std::vector<string_t, tbb::scalable_allocator<string_t>> redisCmd;
	tbb::concurrent_bounded_queue<std::shared_ptr<pair_t>> queue;
public:
	NatsPub(const pt::ptree &config);
	
	/*
	Redis(const pt::ptree &config
	) : host(config.get<std::string>("host", ""))
		, port(config.get<int>("port", 0))
		, unixsocket(config.get<std::string>("unixsocket", ""))
		
		, isRunning(true)
		
		, context(NULL)
		, thread(NULL)
	{
	}
	*/
	
	int init(void);
	int start(void);
	int stop(void);
	int release(void);
	
	inline void push(std::shared_ptr<pair_t> p){
		queue.push(p);
	}
	
	void processWorker(void);
private:
	// constructor
	NatsPub() = delete;
	
	// copy constructor/assignment
	NatsPub(const NatsPub &) = delete;
	NatsPub& operator = (const NatsPub &) = delete;
	
	// move constructor/assignment
	NatsPub(NatsPub &&) = delete;
	NatsPub& operator = (NatsPub &&) = delete;
	
	// destractor
	//~Redis() = delete;
	
public:
	static const char *XADD;
	static const char *SYSTEM_TIMESTAMP_ID;
};

#endif	// __REDIS_HPP__

