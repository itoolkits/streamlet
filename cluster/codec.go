package cluster

import "encoding/json"

func MarshalInstance(instance ServiceInstance) ([]byte, error) {
	return json.Marshal(instance)
}

func UnmarshalInstance(data []byte) (ServiceInstance, error) {
	var instance ServiceInstance
	err := json.Unmarshal(data, &instance)
	return instance, err
}
