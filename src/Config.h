#ifndef __CONFIG_H__
#define __CONFIG_H__

#include <string>

class Config{
public:
	int nochdir;
	int noclose;
	
	bool shutdown;
	Config(const int _nochdir
		, const int _noclose
	) : nochdir(_nochdir)
		, noclose(_noclose)
		, shutdown(false)
	{
	}
	
	~Config() = default;
private:
	// constructor
	Config() = delete;
	
	// copy constructor/assignment
	Config(const Config &) = delete;
	Config& operator = (const Config &) = delete;
	
	// move constructor/assignment
	Config(Config &&) = delete;
	Config& operator = (Config &&) = delete;
	
	// destractor
	//~Config() = delete;
};

extern Config *pConfig;

extern int ConfigRead(const std::string &);
extern void ConfigRelease(void);

#endif	// __CONFIG_H__

