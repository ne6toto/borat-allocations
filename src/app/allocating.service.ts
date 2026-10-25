import { Service } from '@angular/core';
import { Allocation } from './allocation';
import { AllocationRaw } from './allocation.raw';

@Service()
export class AllocatingService {
    // changeDetection: ChangeDetectionStrategy.Eager,

    
  // url = "https://breakoutroom.pythonanywhere.com/allocate";
  url = "http://127.0.0.1:8000/allocate";
  
    async getAllocationsByParticipants(num: number): Promise<AllocationRaw[]> {
      const data = await fetch(`${this.url}/raw/${num}`);
      const resultJson = await data.json();
      console.log(resultJson.allocations);
      // The data is currently returned as an object with a key "allocations" that contains the array of results
      return (await resultJson.allocations) ?? {};
    }

    async getAllocationById(id: number): Promise<Allocation | undefined> {
      const data = await fetch(`${this.url}/raw_id/${id}`);
      const resultJson = await data.json();
      console.log(resultJson);
      return resultJson ?? {};
    }

    submitEmailAddresses(emailList: string) {
      console.log(
        `Email addresses received: emails: ${emailList}.`,
      );
    }

}
