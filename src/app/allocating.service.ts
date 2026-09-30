import { Service } from '@angular/core';
import { Allocation } from './allocation';

@Service()
export class AllocatingService {
    
  allocationExample: Allocation[] = [{
      id: 1,
      numberOfParticipants: 12,
      numberOfRounds: 4,
      display: "12 participants for 4 rounds with 4 groups of size 3",
      matching: [[0, 4, 8], [1, 5, 10], [2, 6, 11], [3, 7, 9],
                  [0, 5, 9], [1, 4, 11], [2, 7, 10], [3, 6, 8],
                  [0, 6, 10], [1, 7, 8], [2, 4, 9], [3, 5, 11],
                  [0, 7, 11], [1, 6, 9], [2, 5, 8], [3, 4, 10]],
    },{
      id: 2,
      numberOfParticipants: 16,
      numberOfRounds: 4,
      display: "16 participants for 5 rounds with 4 groups of size 4",
      matching: [[0, 1, 2, 3], [4, 5, 6, 7], [8, 9, 10, 11], [12, 13, 14, 15],
                  [0, 7, 10, 13], [3, 4, 9, 14], [2, 5, 8, 15], [1, 6, 11, 12],
                  [0, 5, 11, 14], [1, 4, 10, 15], [3, 6, 8, 13], [2, 7, 9, 12],
                  [0, 6, 9, 15], [2, 4, 11, 13], [1, 7, 8, 14], [3, 5, 10, 12],
                  [0, 4, 8, 12], [1, 5, 9, 13], [2, 6, 10, 14], [3, 7, 11, 15]],
    }]

    getAllAllocations(): Allocation[] {
      return this.allocationExample;
    }
  
    getAllocationById(num: number): Allocation | undefined {
      return this.allocationExample.find((allocation) => allocation.id === num);
    }

    submitEmailAddresses(emailList: string) {
      console.log(
        `Email addresses received: emails: ${emailList}.`,
      );
    }

}
