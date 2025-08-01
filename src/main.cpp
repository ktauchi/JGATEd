
#include <string>
#include <iostream>
#include <csignal>
#include <locale>
#include <bitset>
#include <fstream>
#include <sstream>

#include <boost/program_options.hpp>
namespace po = boost::program_options;

#include <boost/multiprecision/cpp_int.hpp>
namespace mp = boost::multiprecision;

#include <boost/asio.hpp>
namespace asio = boost::asio;

#include <boost/format.hpp>

#include <log4cxx/logger.h>

#include <apr_general.h>
#include <apr_version.h>
#include <apu_version.h>

#include <unistd.h>

#include "JGATE.hpp"
//#include "Redis.hpp"
#include "NatsPub.hpp"

static log4cxx::LoggerPtr loggerPtr = log4cxx::Logger::getLogger(__FILE__);

static JGATE *pJGATE = NULL;
static NatsPub *pNatsPub = NULL;

void signalHandler(const boost::system::error_code& error, int signalNumber){
	if(!error){
		LOG4CXX_DEBUG(loggerPtr, "signalHandler - signalNumber: " << signalNumber);
	}
	
}

typedef std::map<price_depth_series_t, int, pdsCompare, tbb::tbb_allocator<std::pair<const price_depth_series_t, int>>> mpds_t;
mpds_t mpds;

int main(int argc, const char * const argv[]){
	std::setlocale(LC_CTYPE, "ja_JP.UTF-8");	// LOG4CXX 日本語出力のおまじない、環境変数は効かない
	
	// エンディアン関連マクロチェック
	{
		int8_t x, y;
		for(int i = 0; i < 8; i++){
			x = (0b00000001 << i);
			PUTBYTE(y, x);
			assert(x == y);
		}
	}
	
	{
		int16_t x, y;
		for(int i = 0; i < 16; i++){
			x = (0b0000000000000001 << i);
			PUTSHORT(y, x);
			assert(x == y);
		}
		
	}
	
	{
		int32_t x, y;
		for(int i = 0; i < 32; i++){
			x = (0b00000000000000000000000000000001 << i);
			PUTLONG(y, x);
			assert(x == y);
		}
	}
	
	{
		int64_t x, y;
		for(int i = 0; i < 64; i++){
			x = (0b0000000000000000000000000000000000000000000000000000000000000001 << i);
			PUTQUAD(y, x);
			assert(x == y);
		}
	}
	
	// サイズチェック
	{
		assert(sizeof(int8_t) == 1);
		assert(sizeof(uint8_t) == 1);
		assert(sizeof(int16_t) == 2);
		assert(sizeof(uint16_t) == 2);
		assert(sizeof(int32_t) == 4);
		assert(sizeof(uint32_t) == 4);
		assert(sizeof(int64_t) == 8);
		assert(sizeof(uint64_t) == 8);
	}
	
	//exit(0);
	
	std::string configFile;
	bool isForce = false;
	std::string newpasswd;
	try{
		po::options_description description(std::string(argv[0]) + " options");
		description.add_options()
			("help", "help message")
			("config", po::value<std::string>(&configFile)->value_name("config.ini")->required(), "config(.ini) file")
			("force", po::bool_switch(&isForce), "force login")
			("newpasswd", po::value<std::string>(&newpasswd), "new password")
		;
		
		po::variables_map vm;
		po::store(po::parse_command_line(argc, argv, description), vm);
		
		if(vm.count("help")){
			std::cout << description << std::endl;
			return 0;
		}
		po::notify(vm);
	}catch(const std::exception &e){
		std::cerr << e.what() << std::endl;
		return -1;
	}catch(...){
		const std::exception_ptr pe = std::current_exception();
		return -1;
	}
	
	int rc;
	
	pt::ptree pt;
	try{
		pt::ini_parser::read_ini(configFile, pt);
		
	}catch(std::exception &e){
		std::cerr << e.what() << std::endl;
	}
	
	//
	
	try{
		pNatsPub = new NatsPub(pt.get_child("nats"));
		
		pJGATE = new JGATE(pt.get_child("JGATE"), *pNatsPub);
		
	}catch(std::exception &e){
		LOG4CXX_ERROR(loggerPtr, e.what());
	}
	
	
	//rc = pRedis->init();
	rc = pNatsPub->init();
	// XXX: Redis -> JGATE の順
	//rc = RedisInitialize();
	if(NATS_OK != rc){
		LOG4CXX_ERROR(loggerPtr, "Redis Initialize failed.");
		return rc;
	}
	pNatsPub->start();
	
	rc = pJGATE->init(isForce, newpasswd);
	if(OMNIAPI_SUCCESS != rc){
		LOG4CXX_ERROR(loggerPtr, "JGATE Initialize failed.");
		pNatsPub->stop();
		pNatsPub->release();
		return rc;
	}
	pJGATE->start();
	
	sigset_t set;
	int sig;
	int *sigptr = &sig;
	int ret_val;
	sigemptyset(&set);
	sigaddset(&set, SIGINT);
	sigaddset(&set, SIGHUP);
	sigaddset(&set, SIGTERM);
	sigprocmask(SIG_BLOCK, &set, NULL);
	
	ret_val = sigwait(&set,sigptr);
	if(-1 == ret_val){
		LOG4CXX_ERROR(loggerPtr, "sigwait failed");
	}else{
		LOG4CXX_INFO(loggerPtr, "sigwait returned with sig: " << *sigptr);
	}
	
	pJGATE->stop();
	
	pNatsPub->stop();
	
	pJGATE->release();
	
	pNatsPub->release();	// join for internal thread
	
	// LOG4CXX 側の終了を待つため、apr_terminate() は発行しない
	//apr_terminate();
	return 0;
}

