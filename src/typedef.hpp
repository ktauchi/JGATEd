#ifndef __TYPEDEF_HPP__
#define __TYPEDEF_HPP__

#include <vector>
#include <string>
#include <map>

#include <tbb/tbb_allocator.h>
#include <tbb/concurrent_vector.h>
//#include <tbb/scalable_allocator.h>

#ifndef ERRLEN
#define ERRLEN 256
#endif	// ERRLEN

typedef std::vector<char, tbb::tbb_allocator<char>> buffer_t;
//typedef tbb::concurrent_vector<char> buffer_t;

typedef std::basic_string<char, std::char_traits<char>, tbb::tbb_allocator<char>> string_t;
template<typename T> inline string_t to_string(T val){
	return string_t(std::to_string((T)val).c_str());
}
template<std::size_t S> inline string_t to_string(const char (&val)[S]){
	return string_t(val, S).c_str();
}

typedef tbb::concurrent_vector<string_t> vector_t;

typedef std::basic_stringstream<char, std::char_traits<char>, tbb::tbb_allocator<char>> stringstream_t;

typedef std::map<string_t, string_t, std::less<string_t>, tbb::tbb_allocator<std::pair<const string_t, string_t>>> map_t;

typedef std::pair<string_t, map_t> pair_t;

#endif	// __TYPEDEF_HPP__

