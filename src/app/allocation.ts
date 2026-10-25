import { AllocationRaw } from "./allocation.raw";

export class Allocation {
    id: number;
    numberOfParticipants: number;
    numberOfRounds: number;
    display: string;
    matching: number[][];

    constructor(raw: AllocationRaw){
        this.id = raw.id;
        this.numberOfParticipants = raw.num_participants;
        this.numberOfRounds = raw.num_rounds;
        this.matching = JSON.parse(raw.matching)
        this.display = `${this.numberOfParticipants} participants for ${this.numberOfRounds} rounds` // with 4 groups of size 3
    }
}
