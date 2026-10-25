import { Pipe } from "@angular/core";
import { AllocationRaw } from "./allocation.raw";

export class Allocation {
    id: number;
    numberOfParticipants: number;
    numberOfRounds: number;
    display: string;
    matching: number[][][];

    constructor(raw: AllocationRaw){
        this.id = raw.id;
        this.numberOfParticipants = raw.num_participants;
        this.numberOfRounds = raw.num_rounds;
        this.matching = JSON.parse(raw.matching)
        this.display = `${this.numberOfParticipants} participants for ${this.numberOfRounds} rounds` // with 4 groups of size 3
    }

    display_matching(){
        return JSON.stringify(this.matching);
    }

    display_matching2(){
        var result = this.matching.map((round) => {round.join(" ")})
        console.log(result);
        return "[\n"+
        result.join(" - ")
        +"\n]"
    }
}
