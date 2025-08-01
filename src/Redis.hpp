#ifndef __REDIS_HPP__
#define __REDIS_HPP__

#include <string>
#include <vector>

#include <hiredis/hiredis.h>

#include <tbb/concurrent_vector.h>
#include <tbb/concurrent_queue.h>
#include <thread>

#include <boost/property_tree/ini_parser.hpp>
namespace pt = boost::property_tree;

#include "typedef.hpp"
#if 0
#endif

typedef tbb::concurrent_vector<string_t> vector_t;

class Redis{
private:
	std::string host;
	int port;
	std::string unixsocket;
	
	bool isRunning;
	redisContext *context;
	std::thread *thread;
	
	//typedef std::vector<string_t, tbb::scalable_allocator<string_t>> redisCmd;
	tbb::concurrent_bounded_queue<vector_t> commandQueue;
public:
	Redis(const pt::ptree &config
	) : host(config.get<std::string>("host", ""))
		, port(config.get<int>("port", 0))
		, unixsocket(config.get<std::string>("unixsocket", ""))
		
		, isRunning(true)
		
		, context(NULL)
		, thread(NULL)
	{
	}
	
	int init(void);
	int start(void);
	int stop(void);
	int release(void);
	
	inline void add(const vector_t &command){
		commandQueue.push(command);
	}
	
	void processWorker(void);
private:
	// constructor
	Redis() = delete;
	
	// copy constructor/assignment
	Redis(const Redis &) = delete;
	Redis& operator = (const Redis &) = delete;
	
	// move constructor/assignment
	Redis(Redis &&) = delete;
	Redis& operator = (Redis &&) = delete;
	
	// destractor
	//~Redis() = delete;
	
public:
	static const char *XADD;
	static const char *SYSTEM_TIMESTAMP_ID;
};

#endif	// __REDIS_HPP__

