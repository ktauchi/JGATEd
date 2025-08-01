
#include <vector>
#include <iostream>

#include <tbb/scalable_allocator.h>

class RVO{
public:
	RVO(){
		std::cout << "constructed" << std::endl;
	}
	RVO(const RVO &rvo){
		std::cout << "copy-constructd" << std::endl;
	}
	RVO(RVO &&rvo){
		std::cout << "move-constructed" << std::endl;
	}
	~RVO(){
		std::cout << "destructed" << std::endl;
	}
};

std::vector<RVO> f(){
	std::vector<RVO> v = std::vector<RVO>(3);
	return v;
}

void g(std::vector<RVO> arg){
	std::cout << "arg.size() = " << arg.size() << std::endl;
}

std::vector<RVO, tbb::scalable_allocator<RVO>> h(){
	std::vector<RVO, tbb::scalable_allocator<RVO>> v = std::vector<RVO, tbb::scalable_allocator<RVO>>(3);
	return v;
}

void i(std::vector<RVO, tbb::scalable_allocator<RVO>> arg){
	std::cout << "arg.size() = " << arg.size() << std::endl;
}

int main(int argc, const char * const argv[]){
	
	std::cout << "<< std <<" << std::endl;
	{
		std::vector<RVO> v = f();
		
		g(f());
	}
	
	std::cout << "<< tbb <<" << std::endl;
	{
		std::vector<RVO, tbb::scalable_allocator<RVO>> v = h();
		i(h());
	}
	
	int p = 0;
	int i = 1;
	std::vector<int, tbb::scalable_allocator<int>> v;
	v.insert(v.begin() + p, i);
	std::cout << "<< v" << std::endl;
	for(auto it = v.begin(); it != v.end(); it++){
		std::cout << *it << std::endl;
	}
	std::cout << "v >>>" << std::endl;
	
	std::cout << "<< v" << std::endl;
	
	v.erase(v.begin() + p);
	std::cout << "v >>>" << std::endl;
	for(auto it = v.begin(); it != v.end(); it++){
		std::cout << *it << std::endl;
	}
	std::cout << "<< v" << std::endl;
	
	return 0;
}

